package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/conductorone/baton-snowflake/pkg/snowflake"
	"google.golang.org/grpc/codes"
)

// pendingStatementStateType marks the bag state, pushed on top of the page's own, that carries a
// statement handed off to the next call. The cursor under it is untouched.
const pendingStatementStateType = "snowflake_pending_statement"

// maxStatementHandoffAge bounds how long a page keeps handing off its statement. Past it the page
// fails with FailedPrecondition, which the SDK does not retry: a retry would carry the same expired
// token and resubmit and cancel the statement forever.
const maxStatementHandoffAge = time.Hour

// pendingStatement is a statement a page handed off to its next call instead of cancelling it.
type pendingStatement struct {
	Handle string `json:"handle"`
	// Since is the page's first handoff (Unix seconds), kept across resubmissions.
	Since int64 `json:"since"`
	// Handoffs changes the token on every handoff: the SDK fails a page whose next token equals
	// its own.
	Handoffs int `json:"handoffs"`
}

type pageToken struct {
	bag     *pagination.Bag
	cursor  string
	pending *pendingStatement
}

func parseCursorFromToken(i string, resourceID *v2.ResourceId) (*pagination.Bag, string, error) {
	page, err := parsePageToken(i, resourceID)
	if err != nil {
		return nil, "", err
	}
	return page.bag, page.cursor, nil
}

// parsePageToken is parseCursorFromToken that also takes off the statement the previous call
// handed off, if any.
func parsePageToken(token string, resourceID *v2.ResourceId) (*pageToken, error) {
	b := &pagination.Bag{}
	if err := b.Unmarshal(token); err != nil {
		return nil, err
	}

	var pending *pendingStatement
	if cur := b.Current(); cur != nil && cur.ResourceTypeID == pendingStatementStateType {
		pending = &pendingStatement{}
		if err := json.Unmarshal([]byte(cur.Token), pending); err != nil {
			return nil, fmt.Errorf("invalid pending statement in page token: %w", err)
		}
		b.Pop()
	}

	if b.Current() == nil {
		b.Push(pagination.PageState{
			ResourceTypeID: resourceID.ResourceType,
			ResourceID:     resourceID.Resource,
		})
	}

	return &pageToken{bag: b, cursor: b.PageToken(), pending: pending}, nil
}

// statementOptions resumes the handed-off statement, if any, and allows another handoff until
// the page expires.
func (p *pageToken) statementOptions(now time.Time) []snowflake.StatementOption {
	if p.pending == nil {
		return []snowflake.StatementOption{snowflake.WithStatementHandoff()}
	}
	opts := []snowflake.StatementOption{snowflake.ResumeStatement(p.pending.Handle)}
	if !p.expired(now) {
		opts = append(opts, snowflake.WithStatementHandoff())
	}
	return opts
}

func (p *pageToken) expired(now time.Time) bool {
	return p.pending != nil && now.Sub(time.Unix(p.pending.Since, 0)) >= maxStatementHandoffAge
}

// handOff returns either an empty page whose token resumes a handed-off statement, or the error
// to return: FailedPrecondition for a statement the expired page cancelled, err otherwise.
func (p *pageToken) handOff(err error, now time.Time) (*rs.SyncOpResults, error) {
	var pendingErr *snowflake.StatementPendingError
	if !errors.As(err, &pendingErr) {
		return nil, err
	}
	if pendingErr.Cancelled {
		if p.expired(now) {
			return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
				"statement did not finish within %s; check the warehouse's load and size", maxStatementHandoffAge), err)
		}
		return nil, err
	}

	next := pendingStatement{Handle: pendingErr.Handle, Since: now.Unix(), Handoffs: 1}
	if p.pending != nil {
		next.Since = p.pending.Since
		next.Handoffs = p.pending.Handoffs + 1
	}
	state, mErr := json.Marshal(next)
	if mErr != nil {
		return nil, err
	}
	p.bag.Push(pagination.PageState{
		ResourceTypeID: pendingStatementStateType,
		ResourceID:     next.Handle,
		Token:          string(state),
	})
	token, mErr := p.bag.Marshal()
	if mErr != nil {
		return nil, err
	}
	return &rs.SyncOpResults{NextPageToken: token}, nil
}

func isLastPage(count int, pageSize int) bool {
	return count < pageSize
}
