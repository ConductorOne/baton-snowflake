package snowflake

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A user name is one path segment of the user REST URL, whatever characters it holds:
// url.JoinPath reads its elements as already escaped, so an unescaped "/" would split the name
// into two segments and a "%" would be decoded or rejected.
func TestCreateUserApiUrl_EscapesTheUserName(t *testing.T) {
	for name, want := range map[string]string{
		"alice":      "/api/v2/users/alice",
		"a/b":        "/api/v2/users/a%2Fb",
		"50%off":     "/api/v2/users/50%25off",
		"q?x":        "/api/v2/users/q%3Fx",
		"Mixed Case": "/api/v2/users/Mixed%20Case",
	} {
		t.Run(name, func(t *testing.T) {
			u, err := createUserApiUrl("https://acct.snowflakecomputing.com", name)
			require.NoError(t, err)
			assert.Equal(t, want, u.EscapedPath())
		})
	}
}

// The statement handle is one path segment of every statement-handle URL.
func TestStatementHandleRequests_EscapeTheHandle(t *testing.T) {
	client, err := New("https://acct.snowflakecomputing.com", JWTConfig{}, &http.Client{})
	require.NoError(t, err)
	ctx := context.Background()
	const handle = "a/b%c"

	get, err := client.GetStatementResponse(ctx, handle)
	require.NoError(t, err)
	assert.Equal(t, "/api/v2/statements/a%2Fb%25c", get.URL.EscapedPath())

	partition, err := client.GetStatementPartition(ctx, handle, 2)
	require.NoError(t, err)
	assert.Equal(t, "/api/v2/statements/a%2Fb%25c", partition.URL.EscapedPath())
	assert.Equal(t, "2", partition.URL.Query().Get("partition"))

	cancel, err := client.CancelStatementRequest(ctx, handle)
	require.NoError(t, err)
	assert.Equal(t, http.MethodPost, cancel.Method)
	assert.Equal(t, "/api/v2/statements/a%2Fb%25c/cancel", cancel.URL.EscapedPath())
}
