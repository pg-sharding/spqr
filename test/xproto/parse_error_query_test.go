//go:build xproto || all

package prep_stmt_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSyntaxErrorIncludesQuery(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err, "startup failed")
	defer func() {
		_ = conn.Close()
	}()

	const query = "SELECT 1 +"
	frontend.Send(&pgproto3.Parse{
		Name:  "syntax_error_query",
		Query: query,
	})
	frontend.Send(&pgproto3.Sync{})
	require.NoError(t, frontend.Flush())

	msg, err := frontend.Receive()
	require.NoError(t, err)
	if !assert.IsType(t, &pgproto3.ErrorResponse{}, msg) {
		return
	}
	errorResponse := msg.(*pgproto3.ErrorResponse)
	assert.Equal(t, spqrerror.PG_SYNTAX_ERROR, errorResponse.Code)
	assert.Equal(t, int32(9), errorResponse.Position)
	assert.Equal(t, query, errorResponse.InternalQuery)

	msg, err = frontend.Receive()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.ReadyForQuery{}, msg)
}
