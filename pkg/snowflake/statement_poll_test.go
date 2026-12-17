package snowflake

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const pollTestHandle = "01b2c3d4-0000-async"

// scriptedReply is one canned response from the statements API.
type scriptedReply struct {
	status int
	body   map[string]interface{}
}

// asyncStatementServer answers the statement POST with post, and each GET on the statement
// handle with the next entry of gets; once gets is exhausted it keeps repeating the last one.
// A POST to {handle}/cancel is counted separately and answered with cancelStatus (200 if unset).
// getDelay holds each GET back that long, or until the client gives up on it. Set cancelStatus
// and getDelay before the first request.
type asyncStatementServer struct {
	*httptest.Server

	cancelStatus int
	getDelay     time.Duration
	// dropGETs closes the connection on every handle GET without answering.
	dropGETs bool

	mu          sync.Mutex
	posts       int
	getCalls    int
	cancelPaths []string
}

func (s *asyncStatementServer) counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.posts, s.getCalls
}

// cancels returns the paths of the cancel requests received so far.
func (s *asyncStatementServer) cancels() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cancelPaths...)
}

const pollTestCancelPath = "/api/v2/statements/" + pollTestHandle + "/cancel"

func newAsyncStatementServer(t *testing.T, post scriptedReply, gets ...scriptedReply) *asyncStatementServer {
	t.Helper()
	s := &asyncStatementServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		var reply scriptedReply
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			s.cancelPaths = append(s.cancelPaths, r.URL.Path)
			reply = scriptedReply{status: http.StatusOK, body: map[string]interface{}{
				"code": "000604", "sqlState": "57014", "message": "SQL execution canceled",
			}}
			if s.cancelStatus != 0 {
				reply.status = s.cancelStatus
			}
		case r.Method == http.MethodPost:
			s.posts++
			reply = post
		case r.Method == http.MethodGet:
			if r.URL.Query().Get("partition") != "" {
				s.mu.Unlock()
				t.Errorf("unexpected partition GET: %s", r.URL)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(gets) == 0 {
				s.mu.Unlock()
				t.Errorf("unexpected handle GET: %s", r.URL)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			reply = gets[min(s.getCalls, len(gets)-1)]
			s.getCalls++
			if s.dropGETs {
				s.mu.Unlock()
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Errorf("hijack: %v", err)
					return
				}
				_ = conn.Close()
				return
			}
			if s.getDelay > 0 {
				s.mu.Unlock()
				select {
				case <-r.Context().Done():
					return
				case <-time.After(s.getDelay):
				}
				s.mu.Lock()
			}
		default:
			s.mu.Unlock()
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_ = json.NewEncoder(w).Encode(reply.body)
	}))
	t.Cleanup(s.Close)
	return s
}

// stillRunning is Snowflake's answer for a statement that has not finished: 202 with the handle
// and no result set.
func stillRunning() scriptedReply {
	return scriptedReply{status: http.StatusAccepted, body: map[string]interface{}{
		"code":            "333334",
		"message":         "Asynchronous execution in progress. Use provided query id to perform query monitoring and management.",
		"statementHandle": pollTestHandle,
	}}
}

// showUsersColumns is the SHOW USERS column layout ListUsers parses.
var showUsersColumns = []string{
	columnName, "login_name", "display_name", "first_name", "last_name", "email", "disabled",
	"snowflake_lock", "default_role", "has_rsa_public_key", "has_password", "last_success_login",
	columnType, "has_mfa", columnComment,
}

func showUsersResult(names ...string) scriptedReply {
	rowTypes := make([]map[string]interface{}, 0, len(showUsersColumns))
	for _, c := range showUsersColumns {
		typ := rowTypeString
		if c == "last_success_login" {
			typ = rowTypeTimestampLtz
		}
		rowTypes = append(rowTypes, map[string]interface{}{"name": c, "type": typ})
	}
	data := make([][]string, 0, len(names))
	for _, n := range names {
		row := make([]string, len(showUsersColumns))
		row[0] = n
		row[1] = n
		row[12] = "PERSON"
		data = append(data, row)
	}
	return scriptedReply{status: http.StatusOK, body: map[string]interface{}{
		"statementHandle": pollTestHandle,
		"resultSetMetaData": map[string]interface{}{
			"numRows":       len(names),
			"rowType":       rowTypes,
			"partitionInfo": []map[string]interface{}{{"rowCount": len(names)}},
		},
		"data": data,
	}}
}

func newPollTestClient(t *testing.T, srv *asyncStatementServer, maxWait time.Duration) *Client {
	t.Helper()
	client, err := New(srv.URL, JWTConfig{}, srv.Client())
	require.NoError(t, err)
	client.statementPoll = statementPollConfig{
		InitialInterval: time.Millisecond,
		MaxInterval:     2 * time.Millisecond,
		MaxWait:         maxWait,
	}
	return client
}

// A page whose SHOW USERS outlives Snowflake's synchronous window is answered with 202, and the
// handle keeps answering 202 until the statement finishes. Reading any of those 202s as the
// result yields zero users, which ends user pagination early and drops every later user from
// the sync.
func TestListUsers_PollsUntilAsyncStatementFinishes(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(),
		stillRunning(), stillRunning(), showUsersResult("ALICE", "BOB"))
	client := newPollTestClient(t, srv, time.Minute)

	users, err := client.ListUsers(context.Background(), "CAROL", 50)
	require.NoError(t, err)

	require.Len(t, users, 2)
	assert.Equal(t, "ALICE", users[0].Username)
	assert.Equal(t, "BOB", users[1].Username)
	posts, gets := srv.counts()
	assert.Equal(t, 1, posts)
	assert.Equal(t, 3, gets, "two still-running polls, then the result")
	assert.Empty(t, srv.cancels(), "a finished statement must not be cancelled")
}

// A statement that is still running when the wait budget runs out must fail the page with a
// retryable code, never return an empty page.
func TestListUsers_StatementStillRunningAfterBudgetIsRetryableError(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	client := newPollTestClient(t, srv, 20*time.Millisecond)

	users, err := client.ListUsers(context.Background(), "", 50)
	require.Error(t, err)
	assert.Nil(t, users)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, err.Error(), "still running")
	assert.Contains(t, err.Error(), pollTestHandle)
	_, gets := srv.counts()
	assert.Greater(t, gets, 1, "the handle should have been polled more than once")
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels(),
		"the abandoned statement must be cancelled, or Snowflake keeps running it next to the retry")
}

// The wait stops short of the caller's context deadline, so the page fails with its own
// retryable error instead of being cut off mid-request by the hosting runtime.
func TestListUsers_PollingStopsBeforeContextDeadline(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	client := newPollTestClient(t, srv, time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), statementPollDeadlineMargin+50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := client.ListUsers(ctx, "", 50)
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.NoError(t, ctx.Err(), "polling should give up before the context deadline")
	assert.Less(t, time.Since(start), statementPollDeadlineMargin)
}

// A lookup answered with 202 polls the handle until the result arrives; read as the result, the
// 202 itself would be an empty user.
func TestGetUser_PollsAsyncStatement(t *testing.T) {
	describe := statementResult200([]string{"property", "value"},
		[]string{"NAME", "ALICE"}, []string{"LOGIN_NAME", "alice"}, []string{"DISPLAY_NAME", "Alice"}, []string{"FIRST_NAME", "null"},
		[]string{"LAST_NAME", "null"}, []string{"EMAIL", "null"}, []string{"DISABLED", "false"}, []string{"SNOWFLAKE_LOCK", "false"},
		[]string{"DEFAULT_ROLE", "null"}, []string{"TYPE", "PERSON"}, []string{"HAS_MFA", "false"}, []string{"COMMENT", "null"},
	)
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), describe)
	client := newPollTestClient(t, srv, time.Minute)

	user, statusCode, err := client.GetUser(context.Background(), nil, "ALICE")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, statusCode)
	require.NotNil(t, user)
	assert.Equal(t, "ALICE", user.Username)
	assert.Equal(t, "alice", user.Login)
}

func TestAwaitStatementResult_Failures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		post     scriptedReply
		gets     []scriptedReply
		wantCode codes.Code
		wantMsg  string
	}{
		{
			name:     "finished statement with no result set",
			post:     stillRunning(),
			gets:     []scriptedReply{{status: http.StatusOK, body: map[string]interface{}{"statementHandle": pollTestHandle}}},
			wantCode: codes.Internal,
			wantMsg:  "has no result set",
		},
		{
			name:     "202 without a statement handle",
			post:     scriptedReply{status: http.StatusAccepted, body: map[string]interface{}{"code": "333334"}},
			wantCode: codes.Internal,
			wantMsg:  "no statement handle",
		},
		{
			name:     "unexpected 2xx while polling",
			post:     stillRunning(),
			gets:     []scriptedReply{{status: http.StatusCreated, body: map[string]interface{}{"statementHandle": pollTestHandle}}},
			wantCode: codes.Internal,
			wantMsg:  "unexpected status 201",
		},
		{
			name: "statement fails while polling",
			post: stillRunning(),
			gets: []scriptedReply{stillRunning(), {status: http.StatusUnprocessableEntity, body: map[string]interface{}{
				"code": "002003", "message": "SQL compilation error", "statementHandle": pollTestHandle,
			}}},
			wantMsg: "SQL compilation error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAsyncStatementServer(t, tc.post, tc.gets...)
			client := newPollTestClient(t, srv, time.Minute)

			users, err := client.ListUsers(context.Background(), "", 50)
			require.Error(t, err)
			assert.Nil(t, users)
			if tc.wantCode != codes.OK {
				assert.Equal(t, tc.wantCode, status.Code(err))
			}
			assert.Contains(t, err.Error(), tc.wantMsg)
		})
	}
}

// Access-control denials reported while polling are classified the same way as denials on the
// POST.
func TestListSchemasInDatabase_AccessDeniedWhilePollingIsPermissionDenied(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(),
		scriptedReply{status: http.StatusUnprocessableEntity, body: map[string]interface{}{
			"code": sqlAccessControlErrorCode, "message": "SQL access control error: Insufficient privileges", "statementHandle": pollTestHandle,
		}})
	client := newPollTestClient(t, srv, time.Minute)

	_, err := client.ListSchemasInDatabase(context.Background(), "DB")
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.ErrorIs(t, err, ErrInsufficientPrivileges)
}

// Removing a programmatic access token polls a 202 like any other statement, so a removal is
// reported as done only once Snowflake has finished it. The result is the one-column "status"
// set Snowflake returns for ALTER USER.
func TestRemoveProgrammaticAccessToken_PollsAsyncStatement(t *testing.T) {
	done := statementResult200([]string{"status"}, []string{"Statement executed successfully."})
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), done)
	client := newPollTestClient(t, srv, time.Minute)

	require.NoError(t, client.RemoveProgrammaticAccessToken(context.Background(), "ALICE", "TOKEN"))
	_, gets := srv.counts()
	assert.Equal(t, 2, gets, "one still-running poll, then the result")
}

// A removal still running when the wait budget runs out is a retryable error, not a success.
func TestRemoveProgrammaticAccessToken_StillRunningIsNotSuccess(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	client := newPollTestClient(t, srv, 20*time.Millisecond)

	err := client.RemoveProgrammaticAccessToken(context.Background(), "ALICE", "TOKEN")
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels())
}

// Issuing a programmatic access token polls a 202 like any other statement. The secret is
// returned only in the finished statement's result: read as the result, the 202 has no rows, so
// the issuance would fail even though Snowflake goes on to create the token.
func TestCreateProgrammaticAccessToken_PollsAsyncStatement(t *testing.T) {
	issued := statementResult200([]string{"token_name", "token_secret"}, []string{"TOKEN", "the-secret"})
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), issued)
	client := newPollTestClient(t, srv, time.Minute)

	secret, err := client.CreateProgrammaticAccessToken(context.Background(), "ALICE", "TOKEN", "", 1)
	require.NoError(t, err)
	assert.Equal(t, "the-secret", secret)
	_, gets := srv.counts()
	assert.Equal(t, 2, gets, "one still-running poll, then the result")
}

// An issuance still running when the wait budget runs out fails with DeadlineExceeded naming the
// statement handle, and the statement is cancelled so Snowflake does not go on to create a token
// whose secret nobody will receive.
func TestCreateProgrammaticAccessToken_StillRunningIsDeadlineExceededAndCancelled(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	client := newPollTestClient(t, srv, 20*time.Millisecond)

	_, err := client.CreateProgrammaticAccessToken(context.Background(), "ALICE", "TOKEN", "", 1)
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, err.Error(), "still running")
	assert.Contains(t, err.Error(), pollTestHandle)
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels())
}

// Reads that go through executeStatement are polled like every other query.
func TestListProgrammaticAccessTokens_PollsAsyncStatement(t *testing.T) {
	tokens := scriptedReply{status: http.StatusOK, body: map[string]interface{}{
		"statementHandle": pollTestHandle,
		"resultSetMetaData": map[string]interface{}{
			"numRows": 1,
			"rowType": []map[string]interface{}{{"name": "name", "type": rowTypeString}, {"name": "expires_at", "type": rowTypeTimestampLtz}},
		},
		"data": [][]string{{"TOKEN", ""}},
	}}
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), tokens)
	client := newPollTestClient(t, srv, time.Minute)

	got, err := client.ListProgrammaticAccessTokens(context.Background(), "ALICE")
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "TOKEN", got[0].Name)
	_, gets := srv.counts()
	assert.Equal(t, 2, gets)
}

// statementResult200 is a finished statement's result with the given text columns and rows.
func statementResult200(columns []string, rows ...[]string) scriptedReply {
	rowTypes := make([]map[string]interface{}, 0, len(columns))
	for _, c := range columns {
		typ := rowTypeString
		if c == columnCreatedOn {
			typ = rowTypeTimestampLtz
		}
		rowTypes = append(rowTypes, map[string]interface{}{"name": c, "type": typ})
	}
	return scriptedReply{status: http.StatusOK, body: map[string]interface{}{
		"statementHandle":   pollTestHandle,
		"resultSetMetaData": map[string]interface{}{"numRows": len(rows), "rowType": rowTypes},
		"data":              rows,
	}}
}

// Single-statement lookups poll a 202 like the listing calls do. Read as the result, the 202
// would be "no rows": GetDatabase and GetAccountRole would report the object as missing, and
// ListSecrets and UserRsa would return nothing.
func TestLookups_PollAsyncStatement(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result scriptedReply
		check  func(t *testing.T, c *Client)
	}{
		{
			name:   "GetDatabase",
			result: statementResult200([]string{columnName, columnOwner, columnKind, columnOrigin}, []string{"DB1", "SYSADMIN", "STANDARD", ""}),
			check: func(t *testing.T, c *Client) {
				db, _, err := c.GetDatabase(context.Background(), "DB1")
				require.NoError(t, err)
				require.NotNil(t, db)
				assert.Equal(t, "DB1", db.Name)
			},
		},
		{
			name:   "GetAccountRole",
			result: statementResult200([]string{columnName}, []string{"ANALYST"}),
			check: func(t *testing.T, c *Client) {
				role, _, err := c.GetAccountRole(context.Background(), nil, "ANALYST")
				require.NoError(t, err)
				require.NotNil(t, role)
				assert.Equal(t, "ANALYST", role.Name)
			},
		},
		{
			name: "ListSecrets",
			result: statementResult200(
				[]string{columnCreatedOn, columnName, columnSchemaName, columnDatabaseName, columnOwner, columnComment, "secret_type", "oauth_scopes", "owner_role_type"},
				[]string{"", "API_KEY", "PUBLIC", "DB1", "SYSADMIN", "", "GENERIC_STRING", "", "ROLE"}),
			check: func(t *testing.T, c *Client) {
				secrets, err := c.ListSecrets(context.Background(), "DB1")
				require.NoError(t, err)
				require.Len(t, secrets, 1)
				assert.Equal(t, "API_KEY", secrets[0].Name)
			},
		},
		{
			name: "UserRsa",
			result: statementResult200([]string{"property", "value", "default", "description"},
				[]string{"NAME", "ALICE", "null", ""}),
			check: func(t *testing.T, c *Client) {
				rsa, err := c.UserRsa(context.Background(), "ALICE")
				require.NoError(t, err)
				require.NotNil(t, rsa)
				assert.Equal(t, "ALICE", rsa.Username)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), tc.result)
			tc.check(t, newPollTestClient(t, srv, time.Minute))
			posts, gets := srv.counts()
			assert.Equal(t, 1, posts)
			assert.Equal(t, 2, gets, "one still-running poll, then the result")
		})
	}
}

// Cancelling the call while it waits between polls stops the wait at once.
func TestListUsers_PollingStopsWhenContextIsCancelled(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	client := newPollTestClient(t, srv, 24*time.Hour)
	client.statementPoll.InitialInterval = time.Hour
	client.statementPoll.MaxInterval = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			if _, gets := srv.counts(); gets > 0 {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	start := time.Now()
	users, err := client.ListUsers(ctx, "", 50)
	require.Error(t, err)
	assert.Nil(t, users)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels(),
		"the cancel request must not reuse the caller's cancelled context")
}

// A handle GET that is slow to answer is cut off at the wait budget's deadline, including the
// first one, so it cannot use up the time kept free for returning the retryable error.
func TestListUsers_SlowHandleGETIsBoundedByTheDeadline(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	srv.getDelay = time.Minute
	client := newPollTestClient(t, srv, 100*time.Millisecond)

	start := time.Now()
	users, err := client.ListUsers(context.Background(), "", 50)
	require.Error(t, err)
	assert.Nil(t, users)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, err.Error(), "still running")
	assert.Less(t, time.Since(start), 10*time.Second)
	_, gets := srv.counts()
	assert.Equal(t, 1, gets, "the first GET is the one cut off")
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels())
}

// Cancelling the caller's context while a handle GET is in flight returns the caller's error,
// not the wait budget's.
func TestListUsers_CallerCancelDuringSlowHandleGETIsPreserved(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	srv.getDelay = time.Minute
	client := newPollTestClient(t, srv, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			if _, gets := srv.counts(); gets > 0 {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	start := time.Now()
	_, err := client.ListUsers(ctx, "", 50)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotEqual(t, codes.DeadlineExceeded, status.Code(err))
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.Equal(t, []string{pollTestCancelPath}, srv.cancels())
}

// Cancelling is best effort: when Snowflake refuses it, the page still fails with the retryable
// "still running" error, not with the cancel's error.
func TestListUsers_FailedCancelKeepsTheOriginalError(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
	srv.cancelStatus = http.StatusUnprocessableEntity
	client := newPollTestClient(t, srv, 20*time.Millisecond)

	_, err := client.ListUsers(context.Background(), "", 50)
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, err.Error(), "still running")
	assert.Len(t, srv.cancels(), 1)
}

// A handle carried in a page token can be gone by the time the next page resumes it: its result
// expired (Snowflake answers 400 with code 000709), or the statement was cancelled (422 with code
// 000604). The page submits the statement again instead of failing.
func TestListUsers_ResumedHandleThatIsGoneIsSubmittedAgain(t *testing.T) {
	for name, gone := range map[string]scriptedReply{
		"not found": {status: http.StatusBadRequest, body: map[string]interface{}{
			"code": "000709", "message": "Statement " + pollTestHandle + " not found",
		}},
		"cancelled": {status: http.StatusUnprocessableEntity, body: map[string]interface{}{
			"code": "000604", "message": "SQL execution canceled", "statementHandle": pollTestHandle,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newAsyncStatementServer(t, showUsersResult("ALICE"), gone)
			client := newPollTestClient(t, srv, time.Minute)

			users, err := client.ListUsers(context.Background(), "", 50, ResumeStatement(pollTestHandle))
			require.NoError(t, err)
			require.Len(t, users, 1)
			posts, gets := srv.counts()
			assert.Equal(t, 1, gets, "the handle is tried first")
			assert.Equal(t, 1, posts, "then the statement is submitted again")
			assert.Empty(t, srv.cancels())
		})
	}
}

// A resumed statement that failed in Snowflake (422 with any code but the cancelled one) returns
// its own error. Submitting it again would repeat the failing work and hide that error.
func TestListUsers_ResumedStatementThatFailedIsNotSubmittedAgain(t *testing.T) {
	for name, failed := range map[string]scriptedReply{
		"SQL error": {status: http.StatusUnprocessableEntity, body: map[string]interface{}{
			"code": "002003", "message": "SQL compilation error", "statementHandle": pollTestHandle,
		}},
		"statement timeout": {status: http.StatusUnprocessableEntity, body: map[string]interface{}{
			"code": "000630", "message": "Statement reached its statement or warehouse timeout", "statementHandle": pollTestHandle,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newAsyncStatementServer(t, showUsersResult("ALICE"), failed)
			client := newPollTestClient(t, srv, time.Minute)

			_, err := client.ListUsers(context.Background(), "", 50, ResumeStatement(pollTestHandle))
			require.Error(t, err)
			assert.Contains(t, err.Error(), failed.body["message"])
			posts, gets := srv.counts()
			assert.Equal(t, 1, gets)
			assert.Zero(t, posts, "a failed statement must not be submitted again")
		})
	}
}

// A 400 without Snowflake's not-found code is a real error, not a gone handle.
func TestListUsers_ResumeKeepsOtherBadRequests(t *testing.T) {
	bad := scriptedReply{status: http.StatusBadRequest, body: map[string]interface{}{
		"code": "390142", "message": "Incoming request does not contain a valid payload.",
	}}
	srv := newAsyncStatementServer(t, showUsersResult("ALICE"), bad)
	client := newPollTestClient(t, srv, time.Minute)

	_, err := client.ListUsers(context.Background(), "", 50, ResumeStatement(pollTestHandle))
	require.Error(t, err)
	posts, _ := srv.counts()
	assert.Zero(t, posts)
}

// Resuming a handle that is still running polls it without submitting the statement again.
func TestListUsers_ResumeStatementPollsWithoutSubmitting(t *testing.T) {
	srv := newAsyncStatementServer(t, stillRunning(), stillRunning(), showUsersResult("ALICE"))
	client := newPollTestClient(t, srv, time.Minute)

	users, err := client.ListUsers(context.Background(), "", 50, ResumeStatement(pollTestHandle))
	require.NoError(t, err)
	require.Len(t, users, 1)
	posts, gets := srv.counts()
	assert.Zero(t, posts)
	assert.Equal(t, 2, gets)
}

// With handoff, a statement still running when the budget runs out, including one whose GET is
// cut off at the deadline, is returned as a *StatementPendingError and left running.
func TestListUsers_HandoffLeavesTheStatementRunning(t *testing.T) {
	for name, delay := range map[string]time.Duration{"budget spent": 0, "slow GET": time.Minute} {
		t.Run(name, func(t *testing.T) {
			srv := newAsyncStatementServer(t, stillRunning(), stillRunning())
			srv.getDelay = delay
			client := newPollTestClient(t, srv, 100*time.Millisecond)

			_, err := client.ListUsers(context.Background(), "", 50, WithStatementHandoff())
			var pending *StatementPendingError
			require.True(t, errors.As(err, &pending), "got %v", err)
			assert.Equal(t, pollTestHandle, pending.Handle)
			assert.Equal(t, codes.DeadlineExceeded, status.Code(err), "still retryable if a caller passes it on")
			assert.Empty(t, srv.cancels(), "a handed-off statement must keep running")
		})
	}
}

// A handle GET that fails without saying anything about the statement (no answer, 429, 5xx) is
// not retried by uhttp. With handoff the statement is left running for the next call; without it
// the statement is cancelled and the error is retryable, so the SDK's retry does not run a second
// copy next to the first.
func TestListUsers_FailedHandleGET(t *testing.T) {
	for name, tc := range map[string]struct {
		get  scriptedReply
		drop bool
	}{
		"503":                {get: scriptedReply{status: http.StatusServiceUnavailable, body: map[string]interface{}{"message": "unavailable"}}},
		"429":                {get: scriptedReply{status: http.StatusTooManyRequests, body: map[string]interface{}{"message": "slow down"}}},
		"dropped connection": {get: stillRunning(), drop: true},
	} {
		t.Run(name+"/handoff", func(t *testing.T) {
			srv := newAsyncStatementServer(t, stillRunning(), tc.get)
			srv.dropGETs = tc.drop
			client := newPollTestClient(t, srv, time.Minute)

			_, err := client.ListUsers(context.Background(), "", 50, WithStatementHandoff())
			var pending *StatementPendingError
			require.True(t, errors.As(err, &pending), "got %v", err)
			assert.Equal(t, pollTestHandle, pending.Handle)
			assert.False(t, pending.Cancelled)
			assert.Empty(t, srv.cancels(), "a handed-off statement must keep running")
		})
		t.Run(name+"/no handoff", func(t *testing.T) {
			srv := newAsyncStatementServer(t, stillRunning(), tc.get)
			srv.dropGETs = tc.drop
			client := newPollTestClient(t, srv, time.Minute)

			_, err := client.ListUsers(context.Background(), "", 50)
			require.Error(t, err)
			assert.Equal(t, codes.Unavailable, status.Code(err))
			assert.Equal(t, []string{pollTestCancelPath}, srv.cancels())
		})
	}
}
