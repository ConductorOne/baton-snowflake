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

// pendingStatementStateType marks the page-token state that carries a statement still running in
// Snowflake. It sits on top of the page's own state in the pagination bag, so the cursor under it
// is untouched and a token without it parses to its cursor.
const pendingStatementStateType = "snowflake_pending_statement"

// maxStatementHandoffAge bounds how long a page keeps handing its statement on to its next call,
// resubmissions of the statement included. Past it the page waits one last budget, cancels the
// statement and fails with FailedPrecondition. That error is not retried: a retry would carry the
// same expired token, submit the statement again and cancel it again, with no end.
const maxStatementHandoffAge = time.Hour

// pendingStatement is a statement a page handed off to its next call instead of cancelling it.
type pendingStatement struct {
	Handle string `json:"handle"`
	// Since is when the page's first handoff began, in Unix seconds. A resubmitted statement keeps
	// it, so maxStatementHandoffAge bounds the page, not one statement.
	Since int64 `json:"since"`
	// Handoffs counts the handoffs so far. It changes the token on every handoff: the SDK fails a
	// page whose next token equals the token it was called with.
	Handoffs int `json:"handoffs"`
}

// pageToken is a page token parsed by parsePageToken.
type pageToken struct {
	bag     *pagination.Bag
	cursor  string
	pending *pendingStatement
}

// parsePageToken is parseCursorFromToken for pages that hand off a still-running statement: it also
// takes off the pending statement the previous call handed off, if there is one.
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

// statementOptions are the client options for this page's statement: resume the handed-off
// statement, if any, and hand it off again while the page is not expired.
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

// expired reports whether the page has handed its statement off for maxStatementHandoffAge.
func (p *pageToken) expired(now time.Time) bool {
	return p.pending != nil && now.Sub(time.Unix(p.pending.Since, 0)) >= maxStatementHandoffAge
}

// handOff decides what a page returns for err, the error of its statement. A
// *snowflake.StatementPendingError that was handed off becomes a page with no resources whose next
// call resumes the statement. One the expired page had to cancel becomes FailedPrecondition. Any
// other error, or a token that cannot be built, is returned as it is; for a pending statement that
// is still a retryable error.
func (p *pageToken) handOff(err error, now time.Time) (*rs.SyncOpResults, error) {
	var pendingErr *snowflake.StatementPendingError
	if !errors.As(err, &pendingErr) {
		return nil, err
	}
	if pendingErr.Cancelled {
		if p.expired(now) {
			return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
				"baton-snowflake: statement did not finish within %s; check the warehouse's load and size", maxStatementHandoffAge), err)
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
