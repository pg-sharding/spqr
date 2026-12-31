//go:build xproto || all

package prep_stmt_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/catalog"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/xproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrepStmtSimple(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmtcache_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_1",
					Query: "select 'Hello, world!';",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_1",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("?column?"),
							TableOID:             0,
							TableAttributeNumber: 0,
							DataTypeOID:          25, /* textoid */
							DataTypeSize:         -1,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "",
					Query: "select 'Hello, world!';",
				},
				&pgproto3.Bind{},

				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "",
					Query: "select 'Hello, world 2!';",
				},
				&pgproto3.Bind{},

				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("?column?"),
							TableOID:             0,
							TableAttributeNumber: 0,
							DataTypeOID:          25, /* textoid */
							DataTypeSize:         -1,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("Hello, world!"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("?column?"),
							TableOID:             0,
							TableAttributeNumber: 0,
							DataTypeOID:          25, /* textoid */
							DataTypeSize:         -1,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("Hello, world 2!"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtParametrizedQuerySimple(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmtcache_sr_1",
					Query: "BEGIN",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_sr_1",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_2",
					Query: "INSERT INTO t (id) VALUES($1);",
				},

				&pgproto3.Describe{
					Name:       "stmtcache_sr_2",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_2",
					Parameters: [][]byte{
						[]byte("1"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_2",
					Parameters: [][]byte{
						{0x0, 0x0, 0x0, 0x1},
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: `SELECT * FROM t`,
				},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_3",
					Query: "ROLLBACK",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_sr_3",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_3",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{
						23,
					},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "begin;",
				},

				&pgproto3.Query{
					String: "SET __spqr__engine_v2 to TRUE;",
				},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_ms_2",
					Query: "INSERT INTO t (id) VALUES($1);",
				},

				&pgproto3.Describe{
					Name:       "stmtcache_sr_ms_2",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_ms_2",
					Parameters: [][]byte{
						[]byte("1"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_ms_2",
					Parameters: [][]byte{
						[]byte("101"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_ms_2",
					Parameters: [][]byte{
						[]byte("1"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: `SELECT * FROM t /*__spqr__execute_on: sh1 */`,
				},

				&pgproto3.Query{
					String: `SELECT * FROM t /*__spqr__execute_on: sh2 */`,
				},

				&pgproto3.Query{
					String: "ROLLBACK;",
				},
			},
			Response: []pgproto3.BackendMessage{

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{
						23,
					},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("101"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmtcache_sr_1_tt",
					Query: "BEGIN",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_sr_1_tt",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_1_tt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_2_tt",
					Query: "INSERT INTO text_table (id) VALUES($1);",
				},

				&pgproto3.Describe{
					Name:       "stmtcache_sr_2_tt",
					ObjectType: 'S',
				},

				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_4_tt",
					Query: "UPDATE text_table SET id = id || $1 WHERE id = $2;",
				},

				&pgproto3.Describe{
					Name:       "stmtcache_sr_2_tt",
					ObjectType: 'S',
				},

				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_2_tt",
					Parameters: [][]byte{
						[]byte("23i923i99032"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_2_tt",
					Parameters: [][]byte{
						[]byte("23i923i99032"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_4_tt",
					Parameters: [][]byte{
						[]byte("zz"),
						[]byte("23i923i99032"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: `SELECT * FROM text_table`,
				},

				&pgproto3.Parse{
					Name:  "stmtcache_sr_3_tt",
					Query: "ROLLBACK",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_sr_3_tt",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_sr_3_tt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{
						catalog.TEXTOID,
					},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{
						catalog.TEXTOID,
					},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("UPDATE 2"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          catalog.TEXTOID,
							DataTypeSize:         -1,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("23i923i99032zz"),
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("23i923i99032zz"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},

				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtSimpleProtoViolation(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckErrAll: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmtcache_v_1",
					Query: "select 'Hello, world!';",
				},
				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
				&pgproto3.Close{
					Name:       "stmtcache_v_1",
					ObjectType: 'S',
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "34000",
					Message:  "portal \"\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
			},
		},

		{
			CheckErrAll: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmtcache_v_2",
					Query: "select 'Hello, world!';",
				},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_v_2",
				},
				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Sync{},

				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
				&pgproto3.Close{
					Name:       "stmtcache_v_2",
					ObjectType: 'S',
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  25,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "34000",
					Message:  "portal \"\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
			},
		},

		{
			CheckErrAll: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Bind{
					PreparedStatement: "out-of-nowhere",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "26000",
					Message:  "prepared statement \"out-of-nowhere\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "corrupt_bind_num",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "corrupt_bind_num",
					Query: "SELECT $1, $2",
				},
				&pgproto3.Bind{
					PreparedStatement:    "corrupt_bind_num",
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText},
					Parameters:           nil,
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_ERRCODE_PROTOCOL_VIOLATION,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtMultishardXproto(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard",
					Query: "CREATE SCHEMA test_schema;",
				},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard",
				},
				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_2",
					Query: "DROP SCHEMA test_schema;",
				},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_2",
				},
				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("CREATE SCHEMA"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DROP SCHEMA"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_t_s",
					Query: "SELECT FROM t /* __spqr__engine_v2: true */;",
				},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_t_s",
				},
				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 0"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_t_s_1",
					Query: "UPDATE t2 SET val = val + 1 /* __spqr__engine_v2: true */;",
				},
				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_t_s_2",
					Query: "SELECT FROM t2 /* __spqr__engine_v2: true */;",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_t_s_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_t_s_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 0"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("UPDATE 0"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Query{String: `BEGIN;`},

				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_t_s_d_1",
					Query: "INSERT INTO t2 (id) values(1)/* __spqr__engine_v2: true */;",
				},
				&pgproto3.Parse{
					Name:  "xproto_ddl_multishard_t_s_d_2",
					Query: "SELECT FROM t2 /* __spqr__engine_v2: true */;",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_t_s_d_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "xproto_ddl_multishard_t_s_d_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{String: `ROLLBACK;`},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtGuardedCreateTable(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	table := "xproto_guarded_create_table"
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err, "startup failed")

	defer func() { _ = conn.Close() }()

	tt := []MessageGroup{{
		Request: []pgproto3.FrontendMessage{
			&pgproto3.Parse{
				Name:  "xproto_guarded_create_table",
				Query: "CREATE TABLE " + table + " (id int) /* __spqr__auto_distribution: ds1, __spqr__distribution_key: id */;",
			},
			&pgproto3.Bind{
				PreparedStatement: "xproto_guarded_create_table",
			},
			&pgproto3.Execute{},
			&pgproto3.Sync{},
			&pgproto3.Parse{
				Name:  "xproto_guarded_drop_table",
				Query: "DROP TABLE " + table + ";",
			},
			&pgproto3.Bind{
				PreparedStatement: "xproto_guarded_drop_table",
			},
			&pgproto3.Execute{},
			&pgproto3.Sync{},
			&pgproto3.Close{
				Name:       "xproto_guarded_create_table",
				ObjectType: 'S',
			},
			&pgproto3.Close{
				Name:       "xproto_guarded_drop_table",
				ObjectType: 'S',
			},
			&pgproto3.Sync{},
		},
		Response: []pgproto3.BackendMessage{
			&pgproto3.ParseComplete{},
			&pgproto3.BindComplete{},
			&pgproto3.CommandComplete{
				CommandTag: []byte("CREATE TABLE"),
			},
			&pgproto3.ReadyForQuery{
				TxStatus: byte(txstatus.TXIDLE),
			},
			&pgproto3.ParseComplete{},
			&pgproto3.BindComplete{},
			&pgproto3.CommandComplete{
				CommandTag: []byte("DROP TABLE"),
			},
			&pgproto3.ReadyForQuery{
				TxStatus: byte(txstatus.TXIDLE),
			},
			&pgproto3.CloseComplete{},
			&pgproto3.CloseComplete{},
			&pgproto3.ReadyForQuery{
				TxStatus: byte(txstatus.TXIDLE),
			},
		},
	}, {
		Request: []pgproto3.FrontendMessage{
			&pgproto3.Query{
				String: "SELECT __spqr__console_execute('ALTER DISTRIBUTION ds1 DETACH RELATION " + table + "')",
			},
		},
		Response: []pgproto3.BackendMessage{
			&pgproto3.RowDescription{
				Fields: []pgproto3.FieldDescription{{
					Name:         []byte("detach relation"),
					DataTypeOID:  25,
					DataTypeSize: -1,
					TypeModifier: -1,
				}},
			},
			&pgproto3.DataRow{Values: [][]byte{[]byte("relation name   -> " + table)}},
			&pgproto3.DataRow{Values: [][]byte{[]byte("distribution id -> ds1")}},
			&pgproto3.CommandComplete{CommandTag: []byte("SELECT 2")},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
		},
	}}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtDescribeAndBind(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmtcache_dab_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_dab_1",
					Query: "select 'Hello, world!';",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_dab_1",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_dab_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("?column?"),
							TableOID:             0,
							TableAttributeNumber: 0,
							DataTypeOID:          25, /* textoid */
							DataTypeSize:         -1,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("Hello, world!"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmtcache_dab_2_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_dab_2_1",
					Query: "BEGIN",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_dab_2_1",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmtcache_dab_2_2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_dab_2_2",
					Query: "ROLLBACK",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_dab_2_2",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmtcache_dab_2_3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_dab_2_3",
					Query: "SELECT * FROM t WHERE id = 1",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_dab_2_3",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmtcache_dab_2_4",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_dab_2_4",
					Query: "INSERT INTO t (id) values (1)",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_dab_2_4",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_dab_2_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_dab_2_4",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_dab_2_3",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmtcache_dab_2_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.NoData{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.NoData{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							TableOID:             0,
							TableAttributeNumber: 1,
							DataTypeOID:          23, /*  */
							DataTypeSize:         4,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.NoData{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtDescribePortalAndBind(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "SHOW transaction_read_only",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("transaction_read_only"),
							DataTypeOID:  25,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("off"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SHOW"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		/* Same test with flush. */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "SHOW transaction_read_only",
				},
				&pgproto3.Flush{},
				&pgproto3.Bind{},
				&pgproto3.Flush{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Flush{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("transaction_read_only"),
							DataTypeOID:  25,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("off"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SHOW"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtNamedPortalBind(t *testing.T) {
	conn, err := getC()
	if err != nil {
		assert.NoError(t, err, "startup failed")
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	frontend := pgproto3.NewFrontend(conn, conn)
	frontend.Send(&pgproto3.StartupMessage{
		ProtocolVersion: 196608,
		Parameters:      getConnectionParams(),
	})
	if err := frontend.Flush(); err != nil {
		assert.NoError(t, err, "startup failed")
	}

	if err := waitRFQ(frontend); err != nil {
		assert.NoError(t, err, "startup failed")
		return
	}

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "named_p_s_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "named_p_s_1",
					Query: "SELECT 1 AS z FROM t WHERE id = $1",
				},
				&pgproto3.Bind{
					PreparedStatement: "named_p_s_1",
					DestinationPortal: "d_p_1",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "named_p_s_1",
				},

				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "d_p_1",
				},
				&pgproto3.Execute{
					Portal: "d_p_1",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 0"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtNamedPortal_NO_TX_bounds(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "named_tx_p_s_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "named_tx_p_s_1",
					Query: "SELECT 1+$1 AS z /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{
					PreparedStatement: "named_tx_p_s_1",
					DestinationPortal: "d_n_tx_p_1",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "named_tx_p_s_1",
				},

				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "d_n_tx_p_1",
				},

				&pgproto3.Close{
					Name:       "named_tx_p_s_2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "named_tx_p_s_2",
					Query: "SELECT 2+$1 AS z /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{
					PreparedStatement: "named_tx_p_s_2",
					DestinationPortal: "d_n_tx_p_2",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "named_tx_p_s_2",
				},

				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "d_n_tx_p_2",
				},

				&pgproto3.Execute{
					Portal: "d_n_tx_p_1",
				},

				&pgproto3.Execute{
					Portal: "d_n_tx_p_2",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{{0x32}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.DataRow{
					Values: [][]byte{{0x33}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtNamedPortal_TX_bounds(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: `BEGIN`,
				},
				&pgproto3.Close{
					Name:       "named_tx_p_s_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "named_tx_p_s_1",
					Query: "SELECT 1+$1 AS z /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{
					PreparedStatement: "named_tx_p_s_1",
					DestinationPortal: "d_tx_p_1",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "named_tx_p_s_1",
				},

				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "d_tx_p_1",
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "named_tx_p_s_2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "named_tx_p_s_2",
					Query: "SELECT 2+$1 AS z /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{
					PreparedStatement: "named_tx_p_s_2",
					DestinationPortal: "d_tx_p_2",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "named_tx_p_s_2",
				},

				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "d_tx_p_2",
				},
				&pgproto3.Sync{},

				&pgproto3.Execute{
					Portal: "d_tx_p_1",
				},
				&pgproto3.Sync{},

				&pgproto3.Execute{
					Portal: "d_tx_p_2",
				},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: `COMMIT`,
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("z"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.DataRow{
					Values: [][]byte{{0x32}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.DataRow{
					Values: [][]byte{{0x33}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("COMMIT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtAdvancedParsing(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt1",
					Query: "BEGIN;",
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmt2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt2",
					Query: "SELECT 11;",
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmt3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt3",
					Query: "ROLLBACK;",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmt1",
				},
				&pgproto3.Execute{},

				&pgproto3.Bind{
					PreparedStatement: "stmt2",
				},
				&pgproto3.Execute{},

				&pgproto3.Bind{
					PreparedStatement: "stmt3",
				},
				&pgproto3.Execute{},

				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("11"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Close{
					Name:       "stmt1-0",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt1-0",
					Query: "set session characteristics as transaction read only;",
				},
				&pgproto3.Close{
					Name:       "stmt1-1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt1-1",
					Query: "BEGIN;",
				},
				&pgproto3.Sync{},
				&pgproto3.Close{
					Name:       "stmt1-2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt1-2",
					Query: "SELECT 12;",
				},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "stmt1-3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt1-3",
					Query: "ROLLBACK;",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "stmt1-0",
				},
				&pgproto3.Execute{},

				&pgproto3.Bind{
					PreparedStatement: "stmt1-1",
				},
				&pgproto3.Execute{},

				&pgproto3.Bind{
					PreparedStatement: "stmt1-2",
				},
				&pgproto3.Execute{},

				&pgproto3.Bind{
					PreparedStatement: "stmt1-3",
				},
				&pgproto3.Execute{},

				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("12"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmtBinaryFormat(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{String: "begin"},
				&pgproto3.Query{String: "insert into t (id) values(1022)"},

				&pgproto3.Close{
					Name:       "stmtcache_ft_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmtcache_ft_1",
					Query: "SELECT * FROM t where id = $1;",
				},
				&pgproto3.Describe{
					Name:       "stmtcache_ft_1",
					ObjectType: 'S',
				},
				&pgproto3.Bind{
					PreparedStatement: "stmtcache_ft_1",
					Parameters: [][]byte{
						// 1022
						{0, 0, 3, 254},
					},
					ParameterFormatCodes: []int16{1},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{String: "rollback"},
			},
			Response: []pgproto3.BackendMessage{

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{23},
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.BindComplete{},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1022"),
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestPrepStmt(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for _, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmt1",
					Query: "select 11 as test",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "stmt1",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("test"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 73, /*txidle*/
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Bind{
					PreparedStatement: "stmt1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("11"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 73, /*txidle*/
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "stmt2",
					Query: "select 22 as test",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "stmt2",
				},
				&pgproto3.Bind{
					PreparedStatement: "stmt2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("test"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("22"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 73, /*txidle*/
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "pstmt1",
					Query: "SELECT set_config($1, $2, $3)",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "pstmt1",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "pstmt1",
					Parameters: [][]byte{
						[]byte("log_statement_stats"),
						[]byte("off"),
						[]byte("false"),
					},
				},
				&pgproto3.Describe{ObjectType: 'P'},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "pstmt2",
					Query: "SELECT pg_is_in_recovery(), current_setting('transaction_read_only')::bool",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "pstmt2",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "pstmt2",
				},
				&pgproto3.Describe{ObjectType: 'P'},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "pstmt1",
					Parameters: [][]byte{
						[]byte("statement_timeout"),
						[]byte("19"),
						[]byte("true"),
					},
				},
				&pgproto3.Describe{ObjectType: 'P'},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{25, 25, 16},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("set_config"),
							DataTypeOID:  25,
							TypeModifier: -1,
							DataTypeSize: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},

				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("set_config"),
							DataTypeOID:  25,
							TypeModifier: -1,
							DataTypeSize: -1,
						},
					},
				},

				&pgproto3.DataRow{Values: [][]byte{
					[]byte("off"),
				}},

				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},

				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},

				/* select pg in recovery */
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("pg_is_in_recovery"),
							DataTypeOID:  16,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
						{
							Name:         []byte("current_setting"),
							DataTypeOID:  16,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("pg_is_in_recovery"),
							DataTypeOID:  16,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
						{
							Name:         []byte("current_setting"),
							DataTypeOID:  16,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
					},
				},

				&pgproto3.DataRow{Values: [][]byte{
					[]byte("f"),
					[]byte("f"),
				}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},

				/* execute again */
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("set_config"),
							DataTypeOID:  25,
							TypeModifier: -1,
							DataTypeSize: -1,
						},
					},
				},

				&pgproto3.DataRow{Values: [][]byte{
					[]byte("19ms"),
				}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: 73,
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					// We don't want to check table OID
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("failed msg no %d", ind))
		}
	}
}

func TestPrepExtendedPipeline(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "sssssdss",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "sssssdss",
					Query: "SELECT 13",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "sssssdss",
				},
				&pgproto3.Sync{},
			},

			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "jodwjdewo",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "jodwjdewo",
					Query: "SELECT 14",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "jodwjdewo",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{PreparedStatement: "jodwjdewo"},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("14"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "n1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "n1",
					Query: "SELECT 15",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "n1",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{PreparedStatement: "n1"},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("15"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "nn1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "nn1",
					Query: "SELECT 16",
				},
				&pgproto3.Bind{PreparedStatement: "nn1"},
				&pgproto3.Execute{},
				&pgproto3.Close{
					Name:       "nn2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "nn2",
					Query: "SELECT 2",
				},
				&pgproto3.Bind{PreparedStatement: "nn2"},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("16"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("2"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "ppl1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "ppl1",
					Query: "BEGIN",
				},
				&pgproto3.Close{
					Name:       "ppl2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "ppl2",
					Query: "ROLLBACK",
				},
				&pgproto3.Close{
					Name:       "ppl3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "ppl3",
					Query: "INSERT INTO t (id) VALUES(1)",
				},
				&pgproto3.Bind{PreparedStatement: "ppl1"},
				&pgproto3.Execute{},
				&pgproto3.Bind{PreparedStatement: "ppl3"},
				&pgproto3.Execute{},
				&pgproto3.Bind{PreparedStatement: "ppl3"},
				&pgproto3.Execute{},
				&pgproto3.Bind{PreparedStatement: "ppl2"},
				&pgproto3.Execute{},

				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "",
					Query: "BEGIN",
				},
				&pgproto3.Bind{PreparedStatement: ""},
				&pgproto3.Execute{},
				&pgproto3.Parse{
					Name:  "",
					Query: "INSERT INTO t (id) VALUES(1)",
				},
				&pgproto3.Bind{PreparedStatement: ""},
				&pgproto3.Execute{},
				&pgproto3.Parse{
					Name:  "",
					Query: "INSERT INTO t (id) VALUES(1)",
				},
				&pgproto3.Bind{PreparedStatement: ""},
				&pgproto3.Execute{},
				&pgproto3.Parse{
					Name:  "",
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{PreparedStatement: ""},
				&pgproto3.Execute{},

				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestXProtoParseCacheAfterMultipleStatements(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}

	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "p",
					Query: "SELECT 1 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "BEGIN; COMMIT",
				},
				&pgproto3.Bind{
					PreparedStatement: "p",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "p",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("COMMIT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	})
}

func TestXProtoParseMultipleStatements(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}

	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "p",
					Query: "SELECT 1; SELECT 2",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_SYNTAX_ERROR,
					Message:  "cannot insert multiple commands into a prepared statement",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
			CheckErrAll: true,
		},
	})
}

func TestPrepExtendedErrorParse(t *testing.T) {
	conn, err := getC()
	if err != nil {
		assert.NoError(t, err, "startup failed")
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	frontend := pgproto3.NewFrontend(conn, conn)
	frontend.Send(&pgproto3.StartupMessage{
		ProtocolVersion: 196608,
		Parameters:      getConnectionParams(),
	})
	if err := frontend.Flush(); err != nil {
		assert.NoError(t, err, "startup failed")
	}

	if err := waitRFQ(frontend); err != nil {
		assert.NoError(t, err, "startup failed")
		return
	}

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "sssssdss",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "sssssdss",
					Query: "SELECT lol", /* should not compile */
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name:  "sssssdss",
					Query: "SELECT lol2", /* should not compile */
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name:  "sssssdss",
					Query: "SELECT 17", /* should compile */
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "sssssdss",
				},
				&pgproto3.Sync{},
			},

			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "column \"lol\" does not exist",
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "column \"lol2\" does not exist",
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestDoubleDescribe(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "dd-1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "dd-1",
					Query: "SELECT 1;",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "dd-1",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "dd-1",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestMultiPortal(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckErrAll: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "mp-0-1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "mp-0-1",
					Query: "SELECT 1",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					DestinationPortal: "",
					PreparedStatement: "mp-0-1",
				},
				&pgproto3.Sync{},

				&pgproto3.Execute{
					Portal: "",
				},
				&pgproto3.Sync{},
			},

			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "34000",
					Message:  "portal \"\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "mp-1-1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "mp-1-1",
					Query: "SELECT 1+0/*__spqr__execute_on: sh1 */",
				},

				&pgproto3.Close{
					Name:       "mp-1-2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "mp-1-2",
					Query: "BEGIN",
				},

				&pgproto3.Close{
					Name:       "mp-1-3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "mp-1-3",
					Query: "ROLLBACK",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					DestinationPortal: "p1",
					PreparedStatement: "mp-1-2",
				},
				&pgproto3.Execute{
					Portal: "p1",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					DestinationPortal: "p2",
					PreparedStatement: "mp-1-1",
				},
				&pgproto3.Execute{
					Portal: "p2",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					DestinationPortal: "p3",
					PreparedStatement: "mp-1-3",
				},
				&pgproto3.Execute{
					Portal: "p3",
				},
				&pgproto3.Sync{},
			},

			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte{0x31}},
				},
				&pgproto3.CommandComplete{

					CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{

					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			SkipCheckCommandTag: true, /*XXX:fix this*/
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "mp-1",
					ObjectType: 'S',
				},
				&pgproto3.Close{
					Name:       "mp-2",
					ObjectType: 'S',
				},
				&pgproto3.Close{
					Name:       "mp-3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "mp-1",
					Query: "SELECT 1+0/*__spqr__execute_on: sh1 */",
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name:  "mp-2",
					Query: "BEGIN",
				},
				&pgproto3.Parse{
					Name:  "mp-3",
					Query: "ABORT",
				},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					DestinationPortal: "p1",
					PreparedStatement: "mp-1",
				},

				&pgproto3.Bind{
					DestinationPortal: "p2",
					PreparedStatement: "mp-2",
				},

				&pgproto3.Execute{
					Portal: "p1",
				},

				&pgproto3.Execute{
					Portal: "p2",
				},

				&pgproto3.Sync{},

				&pgproto3.Close{
					ObjectType: 'P',
					Name:       "p1",
				},

				&pgproto3.Bind{
					DestinationPortal: "p1",
					PreparedStatement: "mp-3",
				},

				&pgproto3.Execute{
					Portal: "p1",
				},

				&pgproto3.Sync{},
			},

			Response: []pgproto3.BackendMessage{

				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},

				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.BindComplete{},

				&pgproto3.DataRow{
					Values: [][]byte{
						{'1'},
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.CommandComplete{
					// CommandTag: []byte("BEGIN"),
				},

				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},

				&pgproto3.CloseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},

				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestUnknownBindStatementError(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for _, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ppp_qqq_1",
					Query: "SELECT now()",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "ppp_qqq_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
					Message:  "prepared statement \"ppp_qqq_2\" does not exist",
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.ErrorResponse:
				/* do not check this */
				retMsgType.Line = 0
				retMsgType.Routine = ""
				retMsgType.Position = 0
				retMsgType.SeverityUnlocalized = ""
				retMsgType.File = ""
			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					// We don't want to check table OID
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("index=%d", ind))
		}
	}
}

func TestUnknownDescribeStatementError(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for _, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ppp_qqq_d_1",
					Query: "SELECT now()",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "ppp_qqq_d_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
					Message:  "prepared statement \"ppp_qqq_d_2\" does not exist",
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.ErrorResponse:
				/* do not check this */
				retMsgType.Line = 0
				retMsgType.Routine = ""
				retMsgType.Position = 0
				retMsgType.SeverityUnlocalized = ""
				retMsgType.File = ""
			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					// We don't want to check table OID
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("index=%d", ind))
		}
	}
}

func TestExtendedErrorIgnoresUntilSync(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for gr, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_1",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_2",
					Query: "SELECT nonexistent_column FROM nonexistent_table",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_3",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_3",
					DestinationPortal: "portal_3",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "wrong_portal",
				},
				&pgproto3.Execute{
					Portal: "portal_3",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PORTAL_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_4",
					Query: "SELECT 2",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_4",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent_2",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "err_test_4",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("2")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("2")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "SELECT 1 / (random() * 0)::int /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Query{String: "SELECT 99 /* __spqr__execute_on: sh1 */"},
				&pgproto3.Sync{},
				&pgproto3.Parse{Query: "SELECT 42 /* __spqr__execute_on: sh1 */"},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "22012",
				},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{Values: [][]byte{[]byte("42")}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{String: "BEGIN"},
				&pgproto3.Parse{
					Query: "SELECT 42 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{Query: "SET LOCAL work_mem = 'invalid'"},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Query{String: "SELECT 99 /* __spqr__execute_on: sh1 */"},
				&pgproto3.Sync{},
				&pgproto3.Query{String: "ROLLBACK"},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{Values: [][]byte{[]byte("42")}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "22023",
				},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXERR)},
				&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_server",
					Query: "SELECT 1 / (random() * 0)::int",
				},
				&pgproto3.Bind{PreparedStatement: "err_test_server"},
				&pgproto3.Execute{},
				&pgproto3.Close{ObjectType: 'S', Name: "err_test_server"},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22012"},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.ErrorResponse:
				retMsgType.File = ""
				retMsgType.Line = 0
				retMsgType.SeverityUnlocalized = ""
				retMsgType.Routine = ""
				retMsgType.Detail = ""
				retMsgType.Message = ""
				retMsgType.Position = 0

				switch me := msg.(type) {
				case *pgproto3.ErrorResponse:
					if me.Code == "" {
						retMsgType.Code = ""
					}
				}

			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("group %d iter %d", gr, ind))
		}
	}
}

func TestXProtoPreparedSetCommandComplete(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 42 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Query: "SET LOCAL work_mem = '4MB'",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	})
}

func TestXProtoBackendParseErrorIgnoresUntilSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "SELECT nonexistent_column /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Query{
					String: "SELECT 99 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Query: "SELECT 42 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42703",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	})
}

func TestSimpleQueryErrorClearsStatementHint(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "SELECT * FROM hint_error_missing /* __spqr__sharding_key: 1 */",
				},
				&pgproto3.Query{
					String: "SHOW __spqr__sharding_key",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.SPQR_OBJECT_NOT_EXIST,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("sharding key"),
							DataTypeOID:  catalog.TEXTOID,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SHOW"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestExtendedBeginBindErrorBeforeSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				// Fail before the first Sync after the extended-protocol BEGIN.
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "SELECT 1",
				},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_ERRCODE_IN_FAILED_SQL_TRANSACTION,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestExtendedErrorDescribeAfterSync(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PORTAL_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Query: "SELECT 1",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		/* TODO: deal with this */
		// {
		// 	CheckCodeOnly: true,
		// 	Request: []pgproto3.FrontendMessage{
		// 		&pgproto3.Query{
		// 			String: "BEGIN",
		// 		},
		// 		&pgproto3.Query{
		// 			String: "SELECT 1/0",
		// 		},
		// 		&pgproto3.Sync{},
		// 		&pgproto3.Query{
		// 			String: "SELECT 1",
		// 		},
		// 		&pgproto3.Sync{},
		// 		&pgproto3.Query{
		// 			String: "ROLLBACK",
		// 		},
		// 	},
		// 	Response: []pgproto3.BackendMessage{
		// 		&pgproto3.CommandComplete{
		// 			CommandTag: []byte("BEGIN"),
		// 		},
		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXACT),
		// 		},
		// 		&pgproto3.ErrorResponse{
		// 			Severity: "ERROR",
		// 			Code:     spqrerror.PG_ERRCODE_DIVISION_BY_ZERO,
		// 		},
		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXERR),
		// 		},

		// 		/* SYNC */
		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXERR),
		// 		},

		// 		/* QUERY */
		// 		&pgproto3.ErrorResponse{
		// 			Severity: "ERROR",
		// 			Code:     spqrerror.PG_ERRCODE_IN_FAILED_SQL_TRANSACTION,
		// 		},

		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXERR),
		// 		},

		// 		/* SYNC */
		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXERR),
		// 		},

		// 		&pgproto3.CommandComplete{
		// 			CommandTag: []byte("ROLLBACK"),
		// 		},
		// 		&pgproto3.ReadyForQuery{
		// 			TxStatus: byte(txstatus.TXIDLE),
		// 		},
		// 	},
		// },
	}
	protoTestRunner(t, frontend, tt)
}

func TestExtendedErrorRollbackAfterSync(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestExtendedErrorWithFlush(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "err_test_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "err_test_1",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},

				&pgproto3.Flush{},

				&pgproto3.Parse{
					Name:  "P0",
					Query: "SELECT 1",
				},

				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "P0",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "err_test_2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "err_test_2",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},
				&pgproto3.Flush{},

				&pgproto3.Parse{
					Name:  "P0",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "P0",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestExtendedErrorImplicitTX(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "err_test_1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "err_test_1",
					Query: "SELECT 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_nonexistent",
				},
				&pgproto3.Execute{},

				&pgproto3.Parse{
					Name:  "P0",
					Query: "SELECT 1",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "P0",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",

					Code: spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestParseErrorThenReuseName(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for gr, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "err_test_1",
					Query: "incorrect query 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				// reuse the name
				&pgproto3.Parse{
					Name:  "err_test_1",
					Query: "select 2",
				},
				&pgproto3.Bind{
					PreparedStatement: "err_test_1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_SYNTAX_ERROR,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("2")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.ErrorResponse:
				retMsgType.File = ""
				retMsgType.Line = 0
				retMsgType.SeverityUnlocalized = ""
				retMsgType.Routine = ""
				retMsgType.Detail = ""
				retMsgType.Message = ""
				retMsgType.InternalQuery = ""
				retMsgType.Position = 0

				switch me := msg.(type) {
				case *pgproto3.ErrorResponse:
					if me.Code == "" {
						retMsgType.Code = ""
					}
				}

			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("group %d iter %d", gr, ind))
		}
	}
}

func TestUsePstmtAfterSimpleQuery(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "P0",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "P0",
					Query: "select 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "P0",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: ";",
				},

				&pgproto3.Bind{
					PreparedStatement: "P0",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.EmptyQueryResponse{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "",
					Query: "select 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: ";",
				},

				&pgproto3.Bind{
					PreparedStatement: "",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.EmptyQueryResponse{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "unnamed prepared statement does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "",
					Query: "select 1",
				},
				&pgproto3.Bind{
					PreparedStatement: "",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestClose(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for gr, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "p1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name: "p1",
				},
				&pgproto3.Close{
					Name:       "p1",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name: "p1",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "p3",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name: "p3",
				},
				&pgproto3.Close{
					Name:       "p3",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "p3",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"p3\" does not exist",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "p2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name: "p2",
				},
				&pgproto3.Bind{
					PreparedStatement: "p2",
					DestinationPortal: "port1",
				},
				&pgproto3.Close{
					Name:       "port1",
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "p-zz1",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name: "p-zz1",
				},
				&pgproto3.Close{
					Name:       "p-zz1",
					ObjectType: 'Z', // this type is malformed
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "invalid CLOSE message subtype 90",
					Code:     spqrerror.PG_ERRCODE_PROTOCOL_VIOLATION,
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.ErrorResponse:
				retMsgType.File = ""
				retMsgType.Line = 0
				retMsgType.SeverityUnlocalized = ""
				retMsgType.Routine = ""
				retMsgType.Detail = ""
			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					// We don't want to check table OID
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("group %d iter msg %d", gr, ind))
		}
	}
}

func TestCloseNonExistedNamedPstmt(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "non-existing-pstmt",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "pstmt",
				},
				&pgproto3.Parse{
					Query: "SELECT 42",
					Name:  "pstmt",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestFlush(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "pstmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Flush{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestDiscardAllRemovesPstmts(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by simple query */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "pstmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DISCARD ALL",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DISCARD ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDiscardAllRemovesPstmtsByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by Execute(DISCARD) */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DISCARD ALL",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DISCARD ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDeallocateRemovesPstmts(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by DEALLOCATE ALL simple query */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DEALLOCATE ALL",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* by DEALLOCATE pstmt simple query */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DEALLOCATE pstmt",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDeallocateRemovesPstmtsByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by Execute(DEALLOCATE ALL) */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "remover",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE ALL",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* by Execute(DEALLOCATE pstmt) */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE pstmt",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDeallocatePrepareRemovesPstmts(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by DEALLOCATE ALL simple query */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DEALLOCATE PREPARE ALL",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* by DEALLOCATE pstmt simple query */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DEALLOCATE PREPARE pstmt",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDeallocatePrepareRemovesPstmtsByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* by Execute(DEALLOCATE ALL) */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "remover",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE PREPARE ALL",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* by Execute(DEALLOCATE pstmt) */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE PREPARE pstmt",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDDL(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	for _, msgroup := range []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Parse{
					Name:  "ddl_xproto_1",
					Query: "ALTER TABLE t DROP CONSTRAINT IF EXISTS some_constraint",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_1",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Parse{
					Name:  "ddl_xproto_2",
					Query: "ALTER TABLE t DROP CONSTRAINT IF EXISTS other_constraint",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_2",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{TxStatus: 73},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_1",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Describe{ObjectType: byte('S'), Name: "ddl_xproto_1"},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_1",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParameterDescription{ParameterOIDs: []uint32{}},
				&pgproto3.NoData{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_1",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Describe{ObjectType: byte('P'), Name: ""},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ddl_xproto_3",
					Query: "ALTER TABLE t DROP CONSTRAINT IF EXISTS some_constraint",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "ddl_xproto_3",
					Parameters:        [][]byte{},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Describe{ObjectType: byte('S'), Name: "ddl_xproto_3"},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("ALTER TABLE")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ParameterDescription{ParameterOIDs: []uint32{}},
				&pgproto3.NoData{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	} {
		for _, msg := range msgroup.Request {
			frontend.Send(msg)
		}
		_ = frontend.Flush()
		backendFinished := false
		for ind, msg := range msgroup.Response {
			if backendFinished {
				break
			}
			retMsg, err := frontend.Receive()
			assert.NoError(t, err)
			switch retMsgType := retMsg.(type) {
			case *pgproto3.NoticeResponse:
				retMsg, err = frontend.Receive()
				assert.NoError(t, err)
			case *pgproto3.RowDescription:
				for i := range retMsgType.Fields {
					// We don't want to check table OID
					retMsgType.Fields[i].TableOID = 0
				}
			case *pgproto3.ReadyForQuery:
				switch msg.(type) {
				case *pgproto3.ReadyForQuery:
					break
				default:
					backendFinished = true
				}
			default:
				break
			}
			assert.Equal(t, msg, retMsg, fmt.Sprintf("iter msg %d", ind))
		}
	}
}

func TestXProtoNamedPortalVirtualPlan(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{{
		Request: []pgproto3.FrontendMessage{
			&pgproto3.Parse{Query: "SELECT pg_is_in_recovery()"},
			&pgproto3.Bind{DestinationPortal: "p"},
			&pgproto3.Execute{Portal: "p"},
			&pgproto3.Sync{},
		},
		Response: []pgproto3.BackendMessage{
			&pgproto3.ParseComplete{},
			&pgproto3.BindComplete{},
			&pgproto3.DataRow{Values: [][]byte{[]byte("f")}},
			&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
			&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
		},
	}})
}

func TestXProtoPureVirtual(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "q1",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "q2",
				},
				&pgproto3.Parse{
					Query: "SELECT 1",
					Name:  "q1",
				},
				&pgproto3.Parse{
					Query: "SELECT pg_is_in_recovery()",
					Name:  "q2",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "q2",
				},
				&pgproto3.Bind{
					PreparedStatement: "q2",
				},
				&pgproto3.Execute{},

				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "q1",
				},
				&pgproto3.Bind{
					PreparedStatement: "q1",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{ParameterOIDs: []uint32{}},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("pg_is_in_recovery"),
							TableOID:             0x0,
							TableAttributeNumber: 0x0,
							DataTypeOID:          catalog.BOOLOID,
							DataTypeSize:         1,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("f")},
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ParameterDescription{ParameterOIDs: []uint32{}},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("?column?"),
							TableOID:             0x0,
							TableAttributeNumber: 0x0,
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
							Format:               0,
						},
					},
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},

		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Parse{
					Query: "SELECT pg_is_in_recovery()",
					Name:  "",
				},
				&pgproto3.Bind{
					PreparedStatement: "q2",
					ResultFormatCodes: []int16{xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte{0}},
				},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestRewriteInsertXproto(t *testing.T) {

	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Query{
					String: "SET __spqr__engine_v2 TO true",
				},

				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Name:  "",
					Query: "INSERT INTO t(id) VALUES(1), (11)",
				},
				&pgproto3.Bind{
					PreparedStatement: "",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "SELECT id FROM t /*__spqr__execute_on: sh1 */;",
				},
				&pgproto3.Query{
					String: "SELECT id FROM t /*__spqr__execute_on: sh2 */;",
				},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							TableAttributeNumber: 1,
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							TableAttributeNumber: 1,
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("11")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestExtendedDistributedInsertSelectUpsert(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET __spqr__.engine_v2 TO true",
				},
				&pgproto3.Query{
					String: "INSERT INTO t2 (id, val) " +
						"VALUES (1, 0), (12, 0), (1000, 0), (2000, 0)",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
			SkipCheckCommandTag: true,
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Query: "INSERT INTO t2 (id, val) SELECT id, 1 FROM t2 WHERE id IN ($1, $2, $3, $4) " +
						"ON CONFLICT (id) DO UPDATE SET val = t2.val + 1",
				},
				&pgproto3.Bind{
					Parameters: [][]byte{
						[]byte("1"),
						[]byte("12"),
						[]byte("1000"),
						[]byte("2000"),
					},
					ParameterFormatCodes: []int16{
						xproto.FormatCodeText,
						xproto.FormatCodeText,
						xproto.FormatCodeText,
						xproto.FormatCodeText,
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
			SkipCheckCommandTag: true,
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "SELECT id, val FROM t2 " +
						"WHERE id IN (1, 12, 1000, 2000) ORDER BY id",
				},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							TableAttributeNumber: 1,
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
						},
						{
							Name:                 []byte("val"),
							TableAttributeNumber: 2,
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1"), []byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("12"), []byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1000"), []byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("2000"), []byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 4"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestSplitUpdateXproto(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{

				&pgproto3.Query{
					String: "SET __spqr__.engine_v2 TO on",
				},

				&pgproto3.Query{
					String: "SET __spqr__.allow_split_update TO on",
				},

				&pgproto3.Query{
					String: "BEGIN;",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES(3)",
				},

				&pgproto3.Parse{
					Name:  "xproto_split_update_p1",
					Query: "UPDATE t SET id = 12 WHERE id = 3;",
				},

				&pgproto3.Bind{
					PreparedStatement: "xproto_split_update_p1",
				},

				&pgproto3.Describe{
					Name:       "",
					ObjectType: 'P',
				},

				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "SELECT * FROM t WHERE id < 10 /*__spqr__execute_on: sh1 */;",
				},

				&pgproto3.Query{
					String: "SELECT * FROM t /*__spqr__execute_on: sh2 */;",
				},

				&pgproto3.Query{
					String: "ROLLBACK;",
				},
			},
			Response: []pgproto3.BackendMessage{

				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},

				&pgproto3.NoData{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("UPDATE 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 0"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          23,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
					},
				},

				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte{0x31, 0x32},
					},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestUUIDBindRouting(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	ctx := context.Background()
	host := os.Getenv("POSTGRES_HOST")
	if host == "" {
		host = "[::1]"
	}
	port := os.Getenv("POSTGRES_PORT")
	if port == "" {
		port = "6432"
	}

	suffix := fmt.Sprintf("%d", os.Getpid())
	distribution := "xproto_uuid_ds_" + suffix
	table := "xproto_uuid_table_" + suffix

	consoleConn, err := pgx.Connect(ctx, fmt.Sprintf(
		"host=%s port=%s user=spqr-console dbname=spqr-console", host, port))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consoleConn.Close(ctx) })
	params := getConnectionParams()
	appDSN := fmt.Sprintf("host=%s port=%s user=%s dbname=%s",
		host, port, params["user"], params["database"])
	if password := params["password"]; password != "" {
		appDSN += " password=" + password
	}
	appConn, err := pgx.Connect(ctx, appDSN)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = appConn.Exec(ctx, "DROP TABLE IF EXISTS "+table)
		_, _ = consoleConn.Exec(ctx, "DROP DISTRIBUTION "+distribution+" CASCADE")
		_ = appConn.Close(ctx)
	})

	for _, query := range []string{
		"CREATE DISTRIBUTION " + distribution + " COLUMN TYPES uuid",
		"CREATE KEY RANGE xproto_uuid_hi_" + suffix + " FROM '88888888-8888-8888-8888-888888888888' ROUTE TO sh2 FOR DISTRIBUTION " + distribution,
		"CREATE KEY RANGE xproto_uuid_lo_" + suffix + " FROM '00000000-0000-0000-0000-000000000000' ROUTE TO sh1 FOR DISTRIBUTION " + distribution,
		"ALTER DISTRIBUTION " + distribution + " ATTACH RELATION " + table + " DISTRIBUTION KEY id",
	} {
		_, err := consoleConn.Exec(ctx, query)
		require.NoError(t, err, query)
	}
	_, err = appConn.Exec(ctx, "CREATE TABLE "+table+" (id uuid)")
	require.NoError(t, err)
	_, err = appConn.Exec(ctx, "INSERT INTO "+table+" (id) VALUES ('88888888-0000-0000-0000-000000000001')")
	require.NoError(t, err)

	query := "SELECT 1 FROM " + table + " WHERE id = $1"
	response := []pgproto3.BackendMessage{
		&pgproto3.ParseComplete{},
		&pgproto3.BindComplete{},
		&pgproto3.DataRow{Values: [][]byte{[]byte("1")}},
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
		&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
	}

	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	binaryUUID := []byte{0x88, 0x88, 0x88, 0x88, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{Query: query, ParameterOIDs: []uint32{2950}},
				&pgproto3.Bind{
					Parameters:           [][]byte{[]byte("88888888000000000000000000000001")},
					ParameterFormatCodes: []int16{xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: response,
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{Query: query, ParameterOIDs: []uint32{2950}},
				&pgproto3.Bind{
					Parameters:           [][]byte{binaryUUID},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: response,
		},
	})
}

func TestHintRoutingXproto(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	unknownHint := &pgproto3.NoticeResponse{
		Severity: "WARNING",
		Code:     "01000",
		Message:  `hint "__spqr__unknown_hint" does not exist`,
	}
	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "RESET ALL",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES(1)",
				},
				&pgproto3.Query{
					String: "SET __spqr__sharding_key = 12",
				},

				&pgproto3.Query{
					String: "SET __spqr__distribution = 'ds1'",
				},
				&pgproto3.Parse{
					Name:  "rh_x_proto_1",
					Query: "SELECT * from t WHERE id < $1",
				},
				&pgproto3.Bind{
					PreparedStatement: "rh_x_proto_1",
					Parameters: [][]byte{
						[]byte("2"),
					},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{0},
				},

				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DELETE FROM t WHERE /* __spqr__sharding_key: 1, __spqr__distribution: ds1 */ id = 1",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("RESET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("DELETE 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "RESET ALL",
				},

				&pgproto3.Query{
					String: "SET __spqr__sharding_key = 1",
				},

				&pgproto3.Query{
					String: "SET __spqr__distribution = 'ds1'",
				},

				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES(1)",
				},

				&pgproto3.Parse{
					Name:  "rh_x_proto_1",
					Query: "SELECT * from t WHERE id < $1",
				},
				&pgproto3.Bind{
					PreparedStatement: "rh_x_proto_1",
					Parameters: [][]byte{
						[]byte("2"),
					},
					//  xproto.FormatCodeText = 0
					ParameterFormatCodes: []int16{0},
				},

				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "DELETE FROM t WHERE /* __spqr__sharding_key: 1, __spqr__distribution: ds1 */ id = 1",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("RESET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				/* TODO: fix order here */

				&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},

				&pgproto3.DataRow{
					Values: [][]byte{
						{byte(0x31)},
					},
				},

				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{CommandTag: []byte("DELETE 1")},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{String: "RESET ALL"},
				&pgproto3.Query{String: "SET __spqr__distribution = 'ds1'"},
				&pgproto3.Query{String: "INSERT INTO t (id) VALUES (1)"},
				&pgproto3.Query{String: "INSERT INTO t (id) VALUES (20) /* __spqr__sharding_key: 20 */"},
				&pgproto3.Parse{
					Name:  "bound_routing_key",
					Query: "SELECT id FROM t WHERE id < $1::int + $2::int",
				},
				&pgproto3.Query{String: "SET __spqr__sharding_key = '$2'"},
				&pgproto3.Bind{
					PreparedStatement: "bound_routing_key",
					Parameters: [][]byte{
						[]byte("2"),
						[]byte("1"),
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement:    "bound_routing_key",
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeBinary},
					Parameters: [][]byte{
						[]byte("2"),
						{0, 0, 0, 12},
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{String: "RESET __spqr__sharding_key"},
				&pgproto3.Query{String: "DELETE FROM t WHERE id = 1"},
				&pgproto3.Parse{
					Query: "SELECT $1 FROM t /* __spqr__sharding_key: $0 */",
				},
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name:  "inline_sharding_key",
					Query: "SELECT $1 FROM t /* __spqr__sharding_key: $1, __spqr__unknown_hint: true */",
				},
				&pgproto3.Bind{
					PreparedStatement: "inline_sharding_key",
					Parameters:        [][]byte{[]byte("20")},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "inline_sharding_key",
					Parameters:        [][]byte{[]byte("1")},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{String: "DELETE FROM t WHERE id = 20"},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("RESET")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},

				&pgproto3.ParseComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("SET")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{Values: [][]byte{[]byte("1")}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},

				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("RESET")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("DELETE 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.ErrorResponse{Severity: "ERROR", Code: spqrerror.SPQR_VALUE_ERROR},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				unknownHint,
				&pgproto3.DataRow{Values: [][]byte{[]byte("20")}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.BindComplete{},
				unknownHint,
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.CommandComplete{CommandTag: []byte("DELETE 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
		{
			CheckErrAll: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "invalid_sharding_key_param",
					Query: "SELECT $1 FROM t /* __spqr__sharding_key: $2 */",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "invalid_sharding_key_param",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.SPQR_VALUE_ERROR,
					Message:  "sharding key parameter $2 does not exist in the prepared statement",
				},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS,
					Message:  "prepared statement \"invalid_sharding_key_param\" does not exist",
				},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
	}

	protoTestRunner(t, frontend, tt)
}

func TestSimpleInTheMiddleOfExtended(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "pstmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},

				&pgproto3.Query{
					String: ";",
				},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},

				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.EmptyQueryResponse{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.BindComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestSimpleExecutePreparedStatementXproto(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	response := []pgproto3.BackendMessage{
		&pgproto3.CloseComplete{},
		&pgproto3.ParseComplete{},
	}
	if !isPurePGTesting() {
		response = append(response,
			&pgproto3.BindComplete{},
			&pgproto3.ParameterDescription{ParameterOIDs: []uint32{}},
		)
	}
	response = append(response,
		&pgproto3.RowDescription{
			Fields: []pgproto3.FieldDescription{
				{
					Name:                 []byte("?column?"),
					TableOID:             0,
					TableAttributeNumber: 0,
					DataTypeOID:          23,
					DataTypeSize:         4,
					TypeModifier:         -1,
					Format:               0,
				},
			},
		},
		&pgproto3.DataRow{
			Values: [][]byte{[]byte("1")},
		},
		&pgproto3.CommandComplete{
			CommandTag: []byte("SELECT 1"),
		},
		&pgproto3.ReadyForQuery{
			TxStatus: byte(txstatus.TXIDLE),
		},
	)

	protoTestRunner(t, frontend, []MessageGroup{{
		Request: []pgproto3.FrontendMessage{
			&pgproto3.Close{
				Name:       "p",
				ObjectType: 'S',
			},
			&pgproto3.Parse{
				Name:  "p",
				Query: "select 1",
			},
			&pgproto3.Query{
				String: "execute p",
			},
		},
		Response: response,
	}})
}

func TestPrepStmtPartialDeploy(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{

		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},

				&pgproto3.Query{
					String: "SET __spqr__.engine_v2 TO true",
				},

				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES(1), (11), (1000), (2000)",
				},

				&pgproto3.Parse{
					Query: "SELECT FROM t WHERE id IN (1, 1000, 2000)",
					Name:  "part_dispatch_p1",
				},

				&pgproto3.Parse{
					Query: "SELECT FROM t WHERE id IN (1, 11, 2000)",
					Name:  "part_dispatch_p2",
				},

				&pgproto3.Parse{
					Query: "SELECT FROM t WHERE id IN (1000, 1)",
					Name:  "part_dispatch_p3",
				},

				&pgproto3.Bind{
					PreparedStatement: "part_dispatch_p1",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "part_dispatch_p2",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "part_dispatch_p3",
				},
				&pgproto3.Execute{},

				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},

				&pgproto3.Query{
					String: "DEALLOCATE ALL",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					// CommandTag: []byte("INSERT 0 4"),
				},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{},
				&pgproto3.DataRow{},
				&pgproto3.DataRow{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 3"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{},
				&pgproto3.DataRow{},
				&pgproto3.DataRow{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 3"),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{},
				&pgproto3.DataRow{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestPendingBeginTrailingComment(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err, "startup failed")
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{String: "BEGIN -- trailing comment"},
				&pgproto3.Query{String: "SELECT 42 AS n"},
				&pgproto3.Query{String: "ROLLBACK"},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("n"),
							DataTypeOID:  catalog.INT4OID,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{Values: [][]byte{[]byte("42")}},
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXACT)},
				&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")},
				&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)},
			},
		},
	})
}

func TestSimpleBeginWithExtendedQueries(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Close{
					Name:       "pstmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: ";",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "COMMIT",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.EmptyQueryResponse{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("COMMIT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestMultiShardUpdateCCXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET __spqr__.engine_v2 TO true",
				},
				&pgproto3.Query{
					String: "INSERT INTO test_3col_table(i, j, ff) VALUES (1, 1, 'test1'), (12, 12, 'test12')",
				},
				&pgproto3.Parse{
					Query: "UPDATE test_3col_table SET ff = 't1' WHERE j = $1",
				},
				&pgproto3.Bind{
					Parameters: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "UPDATE test_3col_table SET ff = 't1' WHERE j = 12",
				},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{},

				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("UPDATE 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("UPDATE 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestPortalDescReuse(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 1 AS a",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Query: "INSERT INTO t (id) VALUES(1)",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{

					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Query: "SELECT 1 AS a",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{

					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("a"),
							DataTypeOID:  catalog.INT4OID,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{{'1'}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("a"),
							DataTypeOID:  catalog.INT4OID,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{{'1'}},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestPostProcess(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.allow_postprocessing TO true",
				},

				&pgproto3.Query{
					String: "SET LOCAL __spqr__.engine_v2 TO true",
				},

				&pgproto3.Parse{
					Query: "SELECT count(1) FROM t",
				},

				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("count"),
							DataTypeOID:  catalog.INT8OID,
							DataTypeSize: 8,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{{'0'}},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.allow_postprocessing TO true",
				},

				&pgproto3.Query{
					String: "SET LOCAL __spqr__.engine_v2 TO true",
				},

				&pgproto3.Parse{
					Query: "SELECT EXISTS(SELECT 1 FROM t)",
				},

				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("exists"),
							DataTypeOID:  catalog.BOOLOID,
							DataTypeSize: 1,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{{'f'}},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.allow_postprocessing TO true",
				},

				&pgproto3.Query{
					String: "SET LOCAL __spqr__.engine_v2 TO true",
				},

				&pgproto3.Parse{
					Query: "SELECT count(1) FROM t WHERE $1",
				},

				&pgproto3.Bind{
					Parameters: [][]byte{[]byte("true")},
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("count"),
							DataTypeOID:  catalog.INT8OID,
							DataTypeSize: 8,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{{'0'}},
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.allow_postprocessing TO true",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.engine_v2 TO true",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (1), (11), (1000)",
				},
				&pgproto3.Parse{
					Query: "SELECT SUM(id) FROM t WHERE $1",
				},
				&pgproto3.Bind{
					Parameters: [][]byte{[]byte("true")},
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("sum"),
							DataTypeOID:  catalog.INT8OID,
							DataTypeSize: 8,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1012")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* test group by with distribution column fast path */
		{
			SkipCheckCommandTag: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.allow_postprocessing TO true",
				},
				&pgproto3.Query{
					String: "SET LOCAL __spqr__.engine_v2 TO true",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (1), (1), (1000)",
				},
				&pgproto3.Parse{
					Query: "SELECT id, COUNT(*) FROM t GROUP BY id HAVING COUNT(*) > 1",
				},
				&pgproto3.Bind{},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:                 []byte("id"),
							DataTypeOID:          catalog.INT4OID,
							DataTypeSize:         4,
							TypeModifier:         -1,
							TableAttributeNumber: 1,
						},
						{
							Name:         []byte("count"),
							DataTypeOID:  catalog.INT8OID,
							DataTypeSize: 8,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1"), []byte("2")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}

	assert.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))

	protoTestRunner(t, frontend, tt)
}

func TestDeallocateAllInBatchByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* DEALLOCATE ALL pipelined with a preceding select — no Sync between them */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "remover",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE ALL",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				/* batch: Bind+Execute pstmt, then Bind+Execute remover, one Sync */
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				/* pstmt was deallocated — Bind must fail */
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		/* DEALLOCATE <name> pipelined with a preceding select — no Sync between them */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "remover",
					Query: "DEALLOCATE pstmt",
				},
				&pgproto3.Parse{
					Name:  "pstmt",
					Query: "select 42",
				},
				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					PreparedStatement: "remover",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "pstmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "prepared statement \"pstmt\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDescribePortalAfterBindDeallocateByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* Bind for DEALLOCATE ALL must create a real portal — Describe P returns NoData */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "deallocate",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "deallocate",
					Query: "DEALLOCATE ALL",
				},
				&pgproto3.Bind{
					PreparedStatement: "deallocate",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DEALLOCATE ALL"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestNamedPortalClearedOnTransactionEnd(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt",
					Query: "select 42/*__spqr__execute_on: sh1 */",
				},
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				/* bind named portal inside the transaction */
				&pgproto3.Bind{
					DestinationPortal: "txp",
					PreparedStatement: "stmt",
				},
				&pgproto3.Execute{
					Portal: "txp",
				},
				/* COMMIT — destroys all portals */
				&pgproto3.Parse{
					Query: "COMMIT",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				/* portal "txp" no longer exists */
				&pgproto3.Execute{
					Portal: "txp",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("COMMIT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},

				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "portal \"txp\" does not exist",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestClosePortalByXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* create named portal, describe, close, re-create, execute */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt",
					Query: "select 42 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					DestinationPortal: "cp1",
					PreparedStatement: "stmt",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "cp1",
				},
				&pgproto3.Close{
					ObjectType: 'P',
					Name:       "cp1",
				},
				&pgproto3.Bind{
					DestinationPortal: "cp1",
					PreparedStatement: "stmt",
				},
				&pgproto3.Execute{
					Portal: "cp1",
				},
				&pgproto3.Parse{
					Query: "COMMIT",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.CloseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("42")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("COMMIT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestTypesInXproto(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* create named portal, describe, close, re-create, execute */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt_types",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt_types",
					Query: "INSERT INTO t_types(id, val, value) VALUES($1, $2, $3)",
				},
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					DestinationPortal: "",
					PreparedStatement: "stmt_types",
					Parameters: [][]byte{
						[]byte("1"),
						[]byte("1"),
						[]byte("1"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText, xproto.FormatCodeText},
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "",
				},
				&pgproto3.Execute{
					Portal: "",
				},

				&pgproto3.Bind{
					DestinationPortal: "",
					PreparedStatement: "stmt_types",
					Parameters: [][]byte{
						[]byte("1"),
						{0x0, 0x0, 0x0, 0x1},
						[]byte("1"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeBinary, xproto.FormatCodeText},
				},
				&pgproto3.Execute{
					Portal: "",
				},

				&pgproto3.Bind{
					DestinationPortal: "",
					PreparedStatement: "stmt_types",
					Parameters: [][]byte{
						[]byte("1"),
						{0x0, 0x0, 0x0, 0x1},
						{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1},
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeBinary, xproto.FormatCodeBinary},
				},
				&pgproto3.Execute{
					Portal: "",
				},

				&pgproto3.Parse{
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.BindComplete{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestTypesInXprotoParamOids(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* create named portal, describe, close, re-create, execute */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt_types_i2",
					ObjectType: 'S',
				},
				&pgproto3.Close{
					Name:       "stmt_types_i4",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt_types_i2",
					Query: "INSERT INTO t_types(id, val, value) VALUES($1, $2, $3)",
					ParameterOIDs: []uint32{
						catalog.INT2OID,
						catalog.INT4OID,
						catalog.INT4OID,
					},
				},
				&pgproto3.Parse{
					Name:  "stmt_types_i4",
					Query: "INSERT INTO t_types(id, val, value) VALUES($1, $2, $3)",
					ParameterOIDs: []uint32{
						catalog.INT4OID,
						catalog.INT4OID,
						catalog.INT4OID,
					},
				},
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					DestinationPortal: "P2",
					PreparedStatement: "stmt_types_i2",
					Parameters: [][]byte{
						{0x0, 0x2},
						{0x0, 0x0, 0x0, 0x3},
						{0x0, 0x0, 0x0, 0x4},
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary, xproto.FormatCodeBinary, xproto.FormatCodeBinary},
				},
				&pgproto3.Bind{
					DestinationPortal: "",
					PreparedStatement: "stmt_types_i4",
					Parameters: [][]byte{
						{0x0, 0x0, 0x0, 0x1},
						{0x0, 0x0, 0x0, 0x1},
						{0x0, 0x0, 0x0, 0x1},
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeBinary, xproto.FormatCodeBinary, xproto.FormatCodeBinary},
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "P2",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "",
				},
				&pgproto3.Execute{
					Portal: "P2",
				},
				&pgproto3.Execute{
					Portal: "",
				},

				&pgproto3.Parse{
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.NoData{},

				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDescribeNonDefaultPortals(t *testing.T) {

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		/* create named portal, describe, close, re-create, execute */
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					Name:       "stmt_portals_d_1",
					ObjectType: 'S',
				},
				&pgproto3.Close{
					Name:       "stmt_portals_d_2",
					ObjectType: 'S',
				},
				&pgproto3.Parse{
					Name:  "stmt_portals_d_1",
					Query: "SELECT FROM t /*__spqr__execute_on: sh1*/",
				},
				&pgproto3.Parse{
					Name:  "stmt_portals_d_2",
					Query: "DELETE FROM t /*__spqr__execute_on: sh1*/",
				},
				&pgproto3.Parse{
					Query: "BEGIN",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Bind{
					DestinationPortal: "P1",
					PreparedStatement: "stmt_portals_d_1",
				},
				&pgproto3.Bind{
					DestinationPortal: "P2",
					PreparedStatement: "stmt_portals_d_2",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "P1",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
					Name:       "P2",
				},

				&pgproto3.Parse{
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.BindComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{},
				&pgproto3.NoData{},

				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestParametrizedInShardingKeyRouting(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET __spqr__engine_v2 TO true",
				},

				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (15)",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (2500)",
				},

				&pgproto3.Parse{
					Name:  "routing_in_stmt",
					Query: "SELECT count(*) FROM t WHERE id IN ($1, $2)",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "routing_in_stmt",
					Parameters: [][]byte{
						[]byte("15"),
						[]byte("2500"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "routing_in_stmt",
					Parameters: [][]byte{
						[]byte("2500"),
						[]byte("15"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "routing_in_stmt",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},

				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestParametrizedShardingKeyRoutingOperators(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	frontend, conn, err := bootstrapConnection(t)
	assert.NoError(t, err, "startup failed")

	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Query{
					String: "SET __spqr__engine_v2 TO true",
				},

				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (15)",
				},
				&pgproto3.Query{
					String: "INSERT INTO t (id) VALUES (2500)",
				},

				&pgproto3.Parse{
					Name:  "routing_or_stmt",
					Query: "SELECT count(*) FROM t WHERE id = $2 or id = $1",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "routing_or_stmt",
					Parameters: [][]byte{
						[]byte("2500"),
						[]byte("15"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Bind{
					PreparedStatement: "routing_or_stmt",
					Parameters: [][]byte{
						[]byte("15"),
						[]byte("2500"),
					},
					ParameterFormatCodes: []int16{xproto.FormatCodeText, xproto.FormatCodeText},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Parse{
					Name:  "routing_in_side_stmt",
					Query: "SELECT count(*) FROM t WHERE id IN ($1, $3) and $2",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "routing_in_side_stmt",
					Parameters: [][]byte{
						[]byte("15"),
						[]byte("true"),
						[]byte("2500"),
					},
					ParameterFormatCodes: []int16{
						xproto.FormatCodeText,
						xproto.FormatCodeText,
						xproto.FormatCodeText,
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},

				&pgproto3.Close{
					Name:       "routing_or_stmt",
					ObjectType: 'S',
				},
				&pgproto3.Close{
					Name:       "routing_in_side_stmt",
					ObjectType: 'S',
				},
				&pgproto3.Sync{},

				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SET"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("1")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 2"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},

				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestXProtoNamedBindPreservesUnnamedPortal(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT $1::int /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{
					Parameters: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.Bind{
					DestinationPortal: "p",
					Parameters: [][]byte{
						[]byte("2"),
					},
				},
				&pgproto3.Execute{},
				&pgproto3.Execute{
					Portal: "p",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("2"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'I',
				},
			},
		},
	})
}

func TestXProtoUnnamedPortalSurvivesSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 1 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Sync{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'I',
				},
			},
		},
	})

	protoTestRunner(t, frontend, []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 1 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Query{
					String: "SELECT 1 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{
						[]byte("1"),
					},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "34000",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'E',
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'I',
				},
			},
		},
	})
}

func TestXProtoClosedUnnamedPortalStaysClosedAfterSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	if !assert.NoError(t, err, "startup failed") {
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	protoTestRunner(t, frontend, []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Query: "SELECT 1 /* __spqr__execute_on: sh1 */",
				},
				&pgproto3.Bind{},
				&pgproto3.Close{
					ObjectType: 'P',
				},
				&pgproto3.Sync{},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: 'T',
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "34000",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'E',
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: 'I',
				},
			},
		},
	})
}

func TestDuplicateParseUnsupportedSavepoint(t *testing.T) {
	if os.Getenv("ODYSSEY_XPROTO_VIRTUAL_TX") != "1" {
		t.Skip("Odyssey's virtual transaction state deliberately does not support savepoints")
	}
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN; SAVEPOINT s",
				},
				&pgproto3.Parse{
					Name:  "duplicate_savepoint",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_savepoint",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
			},
			CheckCodeOnly: true,
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SAVEPOINT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "ROLLBACK TO SAVEPOINT s",
				},
				&pgproto3.Query{
					String: "SAVEPOINT other",
				},
				&pgproto3.Query{
					String: "COMMIT; SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "rollback_to_s",
					Query: "ROLLBACK TO s",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_savepoint",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_sync",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_sync",
					Query: "SELECT 2",
				},
				&pgproto3.Parse{
					Name:  "ignored_sync",
					Query: "SELECT 3",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ignored_sync",
					Query: "SELECT 3",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "ignored_sync",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_sync",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseAfterFlushedExtendedBegin(t *testing.T) {
	for _, query := range []string{"BEGIN", "START TRANSACTION", "BEGIN ISOLATION LEVEL SERIALIZABLE"} {
		t.Run(query, func(t *testing.T) { testDuplicateAfterFlushedBegin(t, query) })
	}
}

func testDuplicateAfterFlushedBegin(t *testing.T, beginQuery string) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()
	beginTag := "BEGIN"
	if beginQuery == "START TRANSACTION" {
		beginTag = "START TRANSACTION"
	}

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "begin_flushed",
					Query: beginQuery,
				},
				&pgproto3.Bind{
					PreparedStatement: "begin_flushed",
				},
				&pgproto3.Execute{},
				&pgproto3.Flush{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte(beginTag),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_flushed",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_flushed",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "begin_flushed",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_flushed",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseDescribeProcedureInAbortedTransaction(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "CREATE PROCEDURE duplicate_describe_proc(INOUT n int) LANGUAGE plpgsql AS 'BEGIN n := n + 1; END'",
				},
				&pgproto3.Parse{
					Name:  "describe_call",
					Query: "CALL duplicate_describe_proc(1)",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "BEGIN",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("CREATE PROCEDURE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_call",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_call",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "describe_call",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "ROLLBACK",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "describe_call",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_call",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "DROP PROCEDURE duplicate_describe_proc(int)",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DROP PROCEDURE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseTransaction(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN; SAVEPOINT s",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SAVEPOINT"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_xproto",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_xproto",
					Query: "SELECT 2",
				},
				&pgproto3.Parse{
					Name:  "ignored_xproto",
					Query: "SELECT 3",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "SELECT 1",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Sync{},
				&pgproto3.Parse{
					Name:  "aborted_parse",
					Query: "SELECT 1",
				},
				&pgproto3.Sync{},
				&pgproto3.Bind{
					PreparedStatement: "duplicate_xproto",
				},
				&pgproto3.Sync{},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "duplicate_xproto",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "rollback_stmt",
					Query: "ROLLBACK",
				},
				&pgproto3.Bind{
					PreparedStatement: "rollback_stmt",
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ignored_xproto",
					Query: "SELECT 3",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "ignored_xproto",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_xproto",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "rollback_stmt",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseRollsBackImplicitTransaction(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "CREATE TABLE duplicate_xproto_tx (v int)",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("CREATE TABLE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_insert",
					Query: "INSERT INTO duplicate_xproto_tx VALUES (1)",
				},
				&pgproto3.Bind{
					PreparedStatement: "duplicate_insert",
				},
				&pgproto3.Execute{},
				&pgproto3.Parse{
					Name:  "duplicate_insert",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_insert",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "SELECT count(*)::int AS n FROM duplicate_xproto_tx",
				},
				&pgproto3.Query{
					String: "DROP TABLE duplicate_xproto_tx",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("n"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("0")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DROP TABLE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseCommitRollsBackWrites(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "CREATE TABLE duplicate_commit_tx (v int)",
				},
				&pgproto3.Query{
					String: "BEGIN; INSERT INTO duplicate_commit_tx VALUES (1)",
				},
				&pgproto3.Parse{
					Name:  "duplicate_commit_write",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_commit_write",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "COMMIT",
				},
				&pgproto3.Query{
					String: "SELECT count(*)::int AS n FROM duplicate_commit_tx",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_commit_write",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "DROP TABLE duplicate_commit_tx",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("CREATE TABLE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("INSERT 0 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{
							Name:         []byte("n"),
							DataTypeOID:  23,
							DataTypeSize: 4,
							TypeModifier: -1,
						},
					},
				},
				&pgproto3.DataRow{
					Values: [][]byte{[]byte("0")},
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("SELECT 1"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("DROP TABLE"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseKeepsBackendAcrossCommitChain(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	send := func(messages ...pgproto3.FrontendMessage) {
		for _, message := range messages {
			frontend.Send(message)
		}
		require.NoError(t, frontend.Flush())
	}
	receive := func() pgproto3.BackendMessage {
		message, err := frontend.Receive()
		require.NoError(t, err)
		return message
	}
	readPID := func() string {
		require.IsType(t, &pgproto3.RowDescription{}, receive())
		row, ok := receive().(*pgproto3.DataRow)
		require.True(t, ok)
		require.Len(t, row.Values, 1)
		require.IsType(t, &pgproto3.CommandComplete{}, receive())
		return string(row.Values[0])
	}

	send(&pgproto3.Query{
		String: "BEGIN; SELECT pg_backend_pid()",
	})
	require.IsType(t, &pgproto3.CommandComplete{}, receive())
	before := readPID()
	require.Equal(t, byte(txstatus.TXACT), receive().(*pgproto3.ReadyForQuery).TxStatus)
	send(
		&pgproto3.Parse{
			Name:  "duplicate_pid",
			Query: "SELECT 1",
		},
		&pgproto3.Parse{
			Name:  "duplicate_pid",
			Query: "SELECT 2",
		},
		&pgproto3.Sync{},
	)
	require.IsType(t, &pgproto3.ParseComplete{}, receive())
	errResponse, ok := receive().(*pgproto3.ErrorResponse)
	require.True(t, ok)
	require.Equal(t, "42P05", errResponse.Code)
	require.Equal(t, byte(txstatus.TXERR), receive().(*pgproto3.ReadyForQuery).TxStatus)
	send(&pgproto3.Query{
		String: "COMMIT AND CHAIN",
	})
	require.Equal(t, "ROLLBACK", string(receive().(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte(txstatus.TXACT), receive().(*pgproto3.ReadyForQuery).TxStatus)
	send(&pgproto3.Query{
		String: "SELECT pg_backend_pid()",
	})
	require.Equal(t, before, readPID())
	require.Equal(t, byte(txstatus.TXACT), receive().(*pgproto3.ReadyForQuery).TxStatus)
	send(&pgproto3.Query{
		String: "ROLLBACK",
	})
	require.IsType(t, &pgproto3.CommandComplete{}, receive())
	require.Equal(t, byte(txstatus.TXIDLE), receive().(*pgproto3.ReadyForQuery).TxStatus)
}

func TestDuplicateParseFlushBeforeSync(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_flush",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_flush",
					Query: "SELECT 2",
				},
				&pgproto3.Flush{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "ignored_flush",
					Query: "SELECT 3",
				},
				&pgproto3.Sync{},
				&pgproto3.Query{
					String: "COMMIT",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "ignored_flush",
					Query: "SELECT 3",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "ignored_flush",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_flush",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseExtendedCommit(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_commit",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_commit",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "extended_commit",
					Query: "COMMIT",
				},
				&pgproto3.Describe{
					ObjectType: 'S',
					Name:       "extended_commit",
				},
				&pgproto3.Bind{
					PreparedStatement: "extended_commit",
				},
				&pgproto3.Describe{
					ObjectType: 'P',
				},
				&pgproto3.Execute{},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ParameterDescription{
					ParameterOIDs: []uint32{},
				},
				&pgproto3.NoData{},
				&pgproto3.BindComplete{},
				&pgproto3.NoData{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_commit",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "extended_commit",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseAfterExtendedBegin(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "begin_extended",
					Query: "BEGIN",
				},
				&pgproto3.Bind{
					PreparedStatement: "begin_extended",
				},
				&pgproto3.Execute{},
				&pgproto3.Parse{
					Name:  "duplicate_begin",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_begin",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "ROLLBACK",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "begin_extended",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_begin",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}

func TestDuplicateParseExistingCommitPortal(t *testing.T) {
	frontend, conn, err := bootstrapConnection(t)
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	tt := []MessageGroup{
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "BEGIN",
				},
				&pgproto3.Parse{
					Name:  "prior_commit",
					Query: "COMMIT",
				},
				&pgproto3.Bind{
					DestinationPortal: "prior_portal",
					PreparedStatement: "prior_commit",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("BEGIN"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXACT),
				},
			},
		},
		{
			CheckCodeOnly: true,
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Parse{
					Name:  "duplicate_prior",
					Query: "SELECT 1",
				},
				&pgproto3.Parse{
					Name:  "duplicate_prior",
					Query: "SELECT 2",
				},
				&pgproto3.Sync{},
				&pgproto3.Execute{
					Portal: "prior_portal",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "42P05",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "25P02",
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXERR),
				},
			},
		},
		{
			Request: []pgproto3.FrontendMessage{
				&pgproto3.Query{
					String: "ROLLBACK",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "prior_commit",
				},
				&pgproto3.Close{
					ObjectType: 'S',
					Name:       "duplicate_prior",
				},
				&pgproto3.Sync{},
			},
			Response: []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{
					CommandTag: []byte("ROLLBACK"),
				},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
				&pgproto3.CloseComplete{},
				&pgproto3.CloseComplete{},
				&pgproto3.ReadyForQuery{
					TxStatus: byte(txstatus.TXIDLE),
				},
			},
		},
	}
	protoTestRunner(t, frontend, tt)
}
