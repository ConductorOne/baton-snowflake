package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-snowflake/pkg/snowflake"
)

// pendingStatementStateType marks the page-token state that carries a statement still running in
// Snowflake. It sits on top of the page's own state in the pagination bag, so the cursor under it
// is untouched and a token without it parses to its cursor.
const pendingStatementStateType = "snowflake_pending_statement"

// maxStatementHandoffAge bounds how long a page keeps handing its statement on to its next call,
// resubmissions of the statement included. Past it the page waits one last budget and cancels the statement, the way paths without a
// page token do, so a statement that never finishes cannot hold the sync until the run ends.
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
// statement, if any, and hand it off again while it is younger than maxStatementHandoffAge.
func (p *pageToken) statementOptions(now time.Time) []snowflake.StatementOption {
	if p.pending == nil {
		return []snowflake.StatementOption{snowflake.WithStatementHandoff()}
	}
	opts := []snowflake.StatementOption{snowflake.ResumeStatement(p.pending.Handle)}
	if now.Sub(time.Unix(p.pending.Since, 0)) < maxStatementHandoffAge {
		opts = append(opts, snowflake.WithStatementHandoff())
	}
	return opts
}

// handOff turns a *snowflake.StatementPendingError into the result of a page with no resources
// whose next call resumes the statement. ok is false for any other error, and also if the token
// cannot be built; the caller then returns err as it is, which for a pending statement is still a
// retryable error.
func (p *pageToken) handOff(err error, now time.Time) (*rs.SyncOpResults, bool) {
	var pendingErr *snowflake.StatementPendingError
	if !errors.As(err, &pendingErr) {
		return nil, false
	}

	next := pendingStatement{Handle: pendingErr.Handle, Since: now.Unix(), Handoffs: 1}
	if p.pending != nil {
		next.Since = p.pending.Since
		next.Handoffs = p.pending.Handoffs + 1
	}
	state, mErr := json.Marshal(next)
	if mErr != nil {
		return nil, false
	}
	p.bag.Push(pagination.PageState{
		ResourceTypeID: pendingStatementStateType,
		ResourceID:     next.Handle,
		Token:          string(state),
	})
	token, mErr := p.bag.Marshal()
	if mErr != nil {
		return nil, false
	}
	return &rs.SyncOpResults{NextPageToken: token}, true
}
