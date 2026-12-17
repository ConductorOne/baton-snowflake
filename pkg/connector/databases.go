package connector

import (
	"context"
	"fmt"
	"strings"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	"github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"

	"github.com/conductorone/baton-snowflake/pkg/snowflake"
)

type databaseBuilder struct {
	resourceType      *v2.ResourceType
	client            *snowflake.Client
	syncSecrets       bool
	excludedDatabases map[string]struct{} // uppercase-normalised names to exclude
}

func (o *databaseBuilder) ResourceType(ctx context.Context) *v2.ResourceType {
	return databaseResourceType
}

func databaseResource(database *snowflake.Database, syncSecrets bool) (*v2.Resource, error) {
	profile := map[string]interface{}{
		profileKeyName:        database.Name,
		"kind":                database.Kind,
		"origin":              database.Origin,
		"is_shared_or_system": database.IsSharedOrSystem(),
	}

	opts := []rs.ResourceOption{
		rs.WithResourceProfile(profile),
		rs.WithAnnotation(&v2.ChildResourceType{ResourceTypeId: tableResourceType.Id}),
	}
	if syncSecrets {
		opts = append(opts, rs.WithAnnotation(&v2.ChildResourceType{ResourceTypeId: secretResourceType.Id}))
	}

	resource, err := rs.NewAppResource(
		database.Name,
		databaseResourceType,
		database.Name,
		nil,
		opts...,
	)
	if err != nil {
		return nil, err
	}

	return resource, nil
}

func (o *databaseBuilder) List(ctx context.Context, parentResourceID *v2.ResourceId, opts rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	page, err := parsePageToken(opts.PageToken.Token, &v2.ResourceId{ResourceType: o.resourceType.Id})
	if err != nil {
		return nil, nil, wrapError(err, "failed to get next page offset")
	}
	bag := page.bag

	now := time.Now()
	databases, err := o.client.ListDatabases(ctx, page.cursor, resourcePageSize, page.statementOptions(now)...)
	if err != nil {
		next, err := page.handOff(err, now)
		if err != nil {
			return nil, nil, wrapError(err, "failed to list databases")
		}
		return nil, next, nil
	}

	var resources []*v2.Resource
	for _, database := range databases {
		if _, excluded := o.excludedDatabases[strings.ToUpper(database.Name)]; excluded {
			continue
		}
		resource, err := databaseResource(&database, o.syncSecrets) // #nosec G601
		if err != nil {
			return nil, nil, wrapError(err, "failed to create database resource")
		}

		resources = append(resources, resource)
	}

	if isLastPage(len(databases), resourcePageSize) {
		return resources, nil, nil
	}

	nextCursor, err := bag.NextToken(databases[len(databases)-1].Name)
	if err != nil {
		return nil, nil, wrapError(err, "failed to create next page cursor")
	}

	return resources, &rs.SyncOpResults{NextPageToken: nextCursor}, nil
}

func (o *databaseBuilder) Entitlements(_ context.Context, resource *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	var rv []*v2.Entitlement

	rv = append(rv, ent.NewAssignmentEntitlement(
		resource,
		ownerEntitlement,
		ent.WithGrantableTo(accountRoleResourceType),
		ent.WithDescription(fmt.Sprintf("Is owned by %s", resource.DisplayName)),
		ent.WithDisplayName(fmt.Sprintf("Is owner of %s", resource.DisplayName)),
	))

	return rv, nil, nil
}

func (o *databaseBuilder) Grants(ctx context.Context, resource *v2.Resource, opts rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	database, _, err := o.client.GetDatabase(ctx, resource.Id.Resource)
	if err != nil {
		return nil, nil, wrapError(err, "failed to get database")
	}
	if database == nil {
		ctxzap.Extract(ctx).Debug("database not resolvable, skipping ownership grant",
			zap.String("database", resource.Id.Resource),
		)
		return nil, nil, nil
	}
	if database.Owner == "" {
		return nil, nil, nil
	}

	owner, _, err := o.client.GetAccountRole(ctx, opts.Session, database.Owner)
	if err != nil {
		// A database is routinely owned by a system role the connector role cannot describe
		// (SYSADMIN, ACCOUNTADMIN), which Snowflake reports as 422/003001. Returning
		// PermissionDenied here cancelled the shared sync context.
		if snowflake.IsInsufficientPrivileges(err) {
			ctxzap.Extract(ctx).Debug("skipping database owner grant: owner role is not describable",
				zap.String("database", resource.Id.Resource), zap.String("owner", database.Owner))
			return nil, &rs.SyncOpResults{}, nil
		}
		return nil, nil, wrapError(err, "failed to get owner account role")
	}
	if owner == nil {
		return nil, nil, nil
	}
	roleResource, err := accountRoleResource(owner)
	if err != nil {
		return nil, nil, wrapError(err, "failed to create owner account role resource")
	}
	grants := []*v2.Grant{
		grant.NewGrant(resource, ownerEntitlement, roleResource.Id, addExpandableOpts(owner.Name)...),
	}

	return grants, nil, nil
}

func newDatabaseBuilder(client *snowflake.Client, syncSecrets bool, excludedDatabases []string) *databaseBuilder {
	excluded := make(map[string]struct{}, len(excludedDatabases))
	for _, name := range excludedDatabases {
		excluded[strings.ToUpper(name)] = struct{}{}
	}
	return &databaseBuilder{
		resourceType:      databaseResourceType,
		client:            client,
		syncSecrets:       syncSecrets,
		excludedDatabases: excluded,
	}
}
