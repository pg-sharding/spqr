//go:build xproto || all

package prep_stmt_test

import (
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalModePreparedRollbackAfterError(t *testing.T) {
	host := os.Getenv("POSTGRES_LOCAL_HOST")
	if host == "" {
		t.Skip("POSTGRES_LOCAL_HOST is not set")
	}
	port := os.Getenv("POSTGRES_LOCAL_PORT")
	if port == "" {
		port = "6432"
	}

	t.Setenv("POSTGRES_HOST", host)
	t.Setenv("POSTGRES_PORT", port)
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err, "startup failed")
	defer func() {
		assert.NoError(t, conn.Close())
	}()

	require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, []MessageGroup{{
		Request: []pgproto3.FrontendMessage{
			&pgproto3.Query{String: "BEGIN"},
			&pgproto3.Parse{Name: "rb", Query: "ROLLBACK"},
			&pgproto3.Parse{Name: "s", Query: "SELECT 1 / $1", ParameterOIDs: []uint32{23}},
			&pgproto3.Bind{PreparedStatement: "s", Parameters: [][]byte{[]byte("0")}},
			&pgproto3.Execute{},
			&pgproto3.Sync{},
			&pgproto3.Bind{PreparedStatement: "rb"},
			&pgproto3.Execute{},
			&pgproto3.Sync{},
			&pgproto3.Close{ObjectType: 'S', Name: "rb"},
			&pgproto3.Close{ObjectType: 'S', Name: "s"},
			&pgproto3.Sync{},
		},
		Response: []pgproto3.BackendMessage{
			&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},
			&pgproto3.ParseComplete{},
			&pgproto3.ParseComplete{},
			&pgproto3.BindComplete{},
			&pgproto3.ErrorResponse{Severity: "ERROR", Message: "division by zero"},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXERR)},
			&pgproto3.BindComplete{},
			&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			&pgproto3.CloseComplete{},
			&pgproto3.CloseComplete{},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
		},
	}})
}
