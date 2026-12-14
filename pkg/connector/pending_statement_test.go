package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-snowflake/pkg/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const handoffTestHandle = "01b2c3d4-0000-handoff"

// handoffServer is a statements API whose statement keeps running until finish is called. The
// POST always answers 202 with handoffTestHandle; GETs on the handle answer 202 until then, and the
// result after.
type handoffServer struct {
	*httptest.Server

	result map[string]any

	mu       sync.Mutex
	finished bool
	posts    int
	gets     int
	cancels  int
}

func newHandoffServer(t *testing.T, result map[string]any) *handoffServer {
	t.Helper()
	s := &handoffServer{result: result}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		running := map[string]any{"code": "333334", "statementHandle": handoffTestHandle}
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			s.cancels++
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "000604"})
		case r.Method == http.MethodPost:
			s.posts++
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(running)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+handoffTestHandle):
			s.gets++
			if !s.finished {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(running)
				return
			}
			_ = json.NewEncoder(w).Encode(s.result)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *handoffServer) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finished = true
}

// counts returns the statement POSTs, handle GETs and cancel requests received so far.
func (s *handoffServer) counts() (int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.posts, s.gets, s.cancels
}

// shortBudgetContext leaves the statement wait a fraction of a second: the wait ends
// statementPollDeadlineMargin before the context deadline.
func shortBudgetContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second+300*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

func handoffResult(columns []string, rows ...[]string) map[string]any {
	return map[string]any{
		"statementHandle":   handoffTestHandle,
		"resultSetMetaData": map[string]any{"numRows": len(rows), "rowType": textColumns(columns...)},
		"data":              rows,
	}
}

// showUsersHandoffResult is a SHOW USERS result with the columns ListUsers parses.
func showUsersHandoffResult(name string) map[string]any {
	columns := []string{
		"name", "login_name", "display_name", "first_name", "last_name", "email", "disabled",
		"snowflake_lock", "default_role", "has_rsa_public_key", "has_password", "last_success_login",
		"type", "has_mfa", "comment",
	}
	rowType := textColumns(columns...)
	rowType[11]["type"] = "timestamp_ltz"
	row := []string{name, name, name, "", "", "", "false", "false", "", "false", "false", "", "PERSON", "false", ""}
	return map[string]any{
		"statementHandle":   handoffTestHandle,
		"resultSetMetaData": map[string]any{"numRows": 1, "rowType": rowType},
		"data":              [][]string{row},
	}
}

// listPage is one call of a List or Grants method under test, returning how many items it
// emitted.
type listPage func(ctx context.Context, token string) (int, *rs.SyncOpResults, error)

func syncersUnderHandoff(t *testing.T) map[string]struct {
	result map[string]any
	call   func(client *snowflake.Client) listPage
} {
	t.Helper()
	return map[string]struct {
		result map[string]any
		call   func(client *snowflake.Client) listPage
	}{
		"users": {
			result: showUsersHandoffResult("ALICE"),
			call: func(client *snowflake.Client) listPage {
				b := newUserBuilder(client, secretOptions{})
				return func(ctx context.Context, token string) (int, *rs.SyncOpResults, error) {
					res, next, err := b.List(ctx, nil, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
					return len(res), next, err
				}
			},
		},
		"databases": {
			result: handoffResult([]string{"name", "owner", "kind", "origin"}, []string{"DB1", "SYSADMIN", "STANDARD", ""}),
			call: func(client *snowflake.Client) listPage {
				b := &databaseBuilder{client: client, resourceType: databaseResourceType}
				return func(ctx context.Context, token string) (int, *rs.SyncOpResults, error) {
					res, next, err := b.List(ctx, nil, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
					return len(res), next, err
				}
			},
		},
		"account roles": {
			result: handoffResult([]string{"name"}, []string{"ANALYST"}),
			call: func(client *snowflake.Client) listPage {
				b := &accountRoleBuilder{client: client, resourceType: accountRoleResourceType}
				return func(ctx context.Context, token string) (int, *rs.SyncOpResults, error) {
					res, next, err := b.List(ctx, nil, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
					return len(res), next, err
				}
			},
		},
		"account role grantees": {
			result: handoffResult([]string{"role", "granted_to", "grantee_name"}, []string{"ANALYST", "USER", "ALICE"}),
			call: func(client *snowflake.Client) listPage {
				b := &accountRoleBuilder{client: client, resourceType: accountRoleResourceType}
				role := &v2.Resource{
					Id:          &v2.ResourceId{ResourceType: accountRoleResourceType.Id, Resource: "ANALYST"},
					DisplayName: "ANALYST",
				}
				return func(ctx context.Context, token string) (int, *rs.SyncOpResults, error) {
					grants, next, err := b.Grants(ctx, role, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
					return len(grants), next, err
				}
			},
		},
	}
}

// A page whose statement outlives the wait hands the statement to its next call in the page token,
// instead of cancelling it and failing: the next call polls the same statement, without submitting
// it again, until it finishes. Each handoff token differs from the one before, because the SDK
// fails a page whose next token equals its own.
func TestHandoff_PageResumesTheRunningStatement(t *testing.T) {
	for name, tc := range syncersUnderHandoff(t) {
		t.Run(name, func(t *testing.T) {
			srv := newHandoffServer(t, tc.result)
			client, err := snowflake.New(srv.URL, snowflake.JWTConfig{}, srv.Client())
			require.NoError(t, err)
			page := tc.call(client)

			n, next, err := page(shortBudgetContext(t), "")
			require.NoError(t, err, "a statement still running is handed off, not an error")
			assert.Zero(t, n)
			require.NotNil(t, next)
			require.NotEmpty(t, next.NextPageToken)
			first := next.NextPageToken

			n, next, err = page(shortBudgetContext(t), first)
			require.NoError(t, err)
			assert.Zero(t, n)
			require.NotNil(t, next)
			assert.NotEqual(t, first, next.NextPageToken, "the SDK rejects an unchanged next page token")

			srv.finish()
			n, _, err = page(shortBudgetContext(t), next.NextPageToken)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "the resumed statement's result is the page")

			posts, gets, cancels := srv.counts()
			assert.Equal(t, 1, posts, "resuming must not submit the statement again")
			assert.Equal(t, 3, gets)
			assert.Zero(t, cancels, "a handed-off statement must not be cancelled")
		})
	}
}

// Past maxStatementHandoffAge the page stops handing the statement on: it waits one more budget,
// cancels the statement and fails with a retryable error, like the paths that have no page token.
func TestHandoff_StopsAfterMaxAge(t *testing.T) {
	srv := newHandoffServer(t, nil)
	client, err := snowflake.New(srv.URL, snowflake.JWTConfig{}, srv.Client())
	require.NoError(t, err)
	b := newUserBuilder(client, secretOptions{})

	page := &pageToken{bag: &pagination.Bag{}}
	page.bag.Push(pagination.PageState{ResourceTypeID: userResourceType.Id})
	page.pending = &pendingStatement{
		Handle:   handoffTestHandle,
		Since:    time.Now().Add(-maxStatementHandoffAge - time.Minute).Unix(),
		Handoffs: 20,
	}
	token, err := page.handOff(&snowflake.StatementPendingError{Handle: handoffTestHandle}, time.Now())
	require.NoError(t, err)

	// FailedPrecondition, not a retryable code: a retry would carry the same expired token and
	// submit and cancel the statement again, forever.
	_, _, err = b.List(shortBudgetContext(t), nil, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token.NextPageToken}})
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	posts, _, cancels := srv.counts()
	assert.Zero(t, posts)
	assert.Equal(t, 1, cancels)
}

// Tokens with no pending statement carry only the cursor, and parse to it.
func TestParsePageToken_TokenWithoutPendingStatement(t *testing.T) {
	bag := &pagination.Bag{}
	token, err := bag.NextToken("CAROL")
	require.NoError(t, err)

	page, err := parsePageToken(token, &v2.ResourceId{ResourceType: userResourceType.Id})
	require.NoError(t, err)
	assert.Equal(t, "CAROL", page.cursor)
	assert.Nil(t, page.pending)
}

// The handoff sits on top of the page's own state, so the cursor under it survives the round trip.
func TestParsePageToken_PendingStatementKeepsTheCursor(t *testing.T) {
	bag := &pagination.Bag{}
	token, err := bag.NextToken("CAROL")
	require.NoError(t, err)
	page, err := parsePageToken(token, &v2.ResourceId{ResourceType: userResourceType.Id})
	require.NoError(t, err)

	next, err := page.handOff(&snowflake.StatementPendingError{Handle: handoffTestHandle}, time.Unix(1000, 0))
	require.NoError(t, err)

	resumed, err := parsePageToken(next.NextPageToken, &v2.ResourceId{ResourceType: userResourceType.Id})
	require.NoError(t, err)
	assert.Equal(t, "CAROL", resumed.cursor)
	require.NotNil(t, resumed.pending)
	assert.Equal(t, pendingStatement{Handle: handoffTestHandle, Since: 1000, Handoffs: 1}, *resumed.pending)
}

// Any other error is returned as it is, not turned into a handoff.
func TestHandOff_IgnoresOtherErrors(t *testing.T) {
	page, err := parsePageToken("", &v2.ResourceId{ResourceType: userResourceType.Id})
	require.NoError(t, err)
	original := status.Error(codes.DeadlineExceeded, "statement still running")
	next, err := page.handOff(original, time.Now())
	assert.Nil(t, next)
	assert.Equal(t, original, err)
}

// A cancelled statement has no handle left to hand off. Before the page expires it stays the
// retryable error the client returned.
func TestHandOff_CancelledStatementIsNotHandedOff(t *testing.T) {
	page, err := parsePageToken("", &v2.ResourceId{ResourceType: userResourceType.Id})
	require.NoError(t, err)
	page.pending = &pendingStatement{Handle: handoffTestHandle, Since: time.Now().Unix(), Handoffs: 1}

	next, err := page.handOff(&snowflake.StatementPendingError{Handle: handoffTestHandle, Cancelled: true}, time.Now())
	assert.Nil(t, next)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}
