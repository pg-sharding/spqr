package spqrparser_test

import (
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
	spqrparser "github.com/pg-sharding/spqr/yacc/console"
)

func TestSimple(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	/*  */
	for _, tt := range []tcase{
		{
			query: "\nSHOW relations",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.RelationsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "SHOW relations (col1, col2)",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.RelationsStr,
				Columns: []string{"col1", "col2"},
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "SHOW clients (client_id, user)",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.ClientsStr,
				Columns: []string{"client_id", "user"},
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "SHOW two_phase_tx",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.TwoPhaseTXStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "\nSHOW \n relations",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.RelationsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "SHOW hosts (alive, rw, time)",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.HostsStr,
				Columns: []string{"alive", "rw", "time"},
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "SHOW hosts_extended",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.HostsExtendedStr,
				Columns: nil,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "\nSHOW \n relations \n\n;",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.RelationsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: "BEGIN;",
			exp:   &spqrparser.Begin{},
			err:   nil,
		},
		{
			query: "COMMIT;",
			exp:   &spqrparser.Commit{},
			err:   nil,
		},
		{
			query: "ROLLBACK;",
			exp:   &spqrparser.Rollback{},
			err:   nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

// TestSyntaxErrorPosition verifies that parse errors carry 1-based
// position of the offending token (or end of input), so psql can
// draw the error cursor.
func TestSyntaxErrorPosition(t *testing.T) {
	assert := assert.New(t)

	for _, tt := range []struct {
		query string
		pos   int32
	}{
		{query: "SELECT 1", pos: 8},
		{query: "SHOWW clients", pos: 1},
		{query: "SHOW clients extra", pos: 14},
		{query: "  SHOW clients extra;", pos: 16},
		{query: "SHOW ;", pos: 6},
		{query: "SHOW cl@ents", pos: 8},
		{query: "CREATE DISTRIBUTION ds1 COLUMN TYPES integer extra", pos: 46},
		{query: "REDISTRIBUTE KEY RANGE krid1 TO sh1 BATCH SIZE -1;", pos: 48},
		/* unexpected end of input points right past the last character */
		{query: "SHOW", pos: 5},
		{query: "CREATE DISTRIBUTION", pos: 20},
	} {
		_, err := spqrparser.Parse(tt.query)

		var spErr *spqrerror.SpqrError
		if !assert.ErrorAs(err, &spErr, "query %q", tt.query) {
			continue
		}
		assert.Equal(spqrerror.PG_SYNTAX_ERROR, spErr.ErrorCode, "query %q", tt.query)
		assert.Equal(tt.pos, spErr.Position, "query %q", tt.query)
		assert.ErrorContains(err, "syntax error", "query %q", tt.query)
	}
}

// TestEmptyQuery verifies empty-query (nil statement) semantics.
//
// Each semicolon terminates a statement; the segment before a semicolon is an
// empty query (nil) when it contains no command. A trailing semicolon does not
// produce a spurious empty query, but an intermediate/leading semicolon does.
func TestEmptyQuery(t *testing.T) {
	assert := assert.New(t)

	// showClients and showPools are the exact statements produced for the
	// corresponding queries (see TestSimpleShow).
	showClients := func() *spqrparser.Show {
		return &spqrparser.Show{
			Cmd:     spqrparser.ClientsStr,
			Where:   &lyx.AExprEmpty{},
			GroupBy: spqrparser.GroupByClauseEmpty{},
		}
	}
	showPools := func() *spqrparser.Show {
		return &spqrparser.Show{
			Cmd:     spqrparser.PoolsStr,
			Where:   &lyx.AExprEmpty{},
			GroupBy: spqrparser.GroupByClauseEmpty{},
		}
	}

	type tcase struct {
		query string
		exp   []spqrparser.Statement
	}

	for _, tt := range []tcase{
		{query: "", exp: []spqrparser.Statement{nil}},
		{query: ";", exp: []spqrparser.Statement{nil}},
		{query: ";;", exp: []spqrparser.Statement{nil, nil}},
		{query: ";;;", exp: []spqrparser.Statement{nil, nil, nil}},
		{query: "   ", exp: []spqrparser.Statement{nil}},
		{query: " ; ", exp: []spqrparser.Statement{nil}},
		{query: "SHOW clients", exp: []spqrparser.Statement{showClients()}},
		{query: "SHOW clients;", exp: []spqrparser.Statement{showClients()}},
		{query: "SHOW clients;;", exp: []spqrparser.Statement{showClients(), nil}},
		{query: "; SHOW clients", exp: []spqrparser.Statement{nil, showClients()}},
		{query: "SHOW clients; SHOW pools", exp: []spqrparser.Statement{showClients(), showPools()}},
		{query: "SHOW clients;; SHOW pools", exp: []spqrparser.Statement{showClients(), nil, showPools()}},
		{query: "SELECT * FROM clients", exp: []spqrparser.Statement{showClients()}},
	} {
		tmp, err := spqrparser.Parse(tt.query)
		assert.NoError(err, "query %q", tt.query)
		assert.Equal(tt.exp, tmp, "query %q", tt.query)
	}
}

func TestSimpleTrace(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	/*  */
	for _, tt := range []tcase{
		{
			query: "START TRACE ALL MESSAGES",
			exp: &spqrparser.TraceStmt{
				All: true,
			},
			err: nil,
		},

		{
			query: "START TRACE CLIENT 129191;",
			exp: &spqrparser.TraceStmt{
				Client: 129191,
			},
			err: nil,
		},

		{
			query: "STOP TRACE MESSAGES",
			exp:   &spqrparser.StopTraceStmt{},
			err:   nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestSimpleShow(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	/* POOLS STATS LISTS SERVERS CLIENTS DATABASES BACKEND_CONNECTIONS */
	for _, tt := range []tcase{
		{
			query: "SHOW version",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.VersionStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		/* case insensitive */
		{
			query: "ShOw versIon",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.VersionStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "ShOw pools",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.PoolsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},

		{
			query: "ShOw instance",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.InstanceStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: "ShOw clients",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.ClientsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: "ShOw DATABASES",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.DatabasesStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: "ShOw BACKEND_CONNECTIONS",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.BackendConnectionsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: "SHOW move_stats",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.MoveStatsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
		},
		{
			query: "SHOW users",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.Users,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
		},
		{
			query: "SHOW tsa_cache",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.TsaCacheStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
		},
		{
			query: "SHOW redistribute_tasks",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.RedistributeTasksStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestSimpleWhere(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "SHOW clients where user = 'usr1';",
			exp: &spqrparser.Show{
				Cmd: spqrparser.ClientsStr,
				Where: &lyx.AExprOp{
					Left: &lyx.ColumnRef{
						ColName: "user",
					},
					Right: &lyx.AExprSConst{
						Value: "usr1",
					},
					Op: "=",
				},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
		{
			query: `SHOW relations WHERE distribution_id = 'ds1';`,
			exp: &spqrparser.Show{
				Cmd: spqrparser.RelationsStr,
				Where: &lyx.AExprOp{
					Left: &lyx.ColumnRef{
						ColName: "distribution_id",
					},
					Right: &lyx.AExprSConst{
						Value: "ds1",
					},
					Op: "=",
				},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestNestedWhere(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "SHOW clients where user = 'usr1' or dbname = 'db1';",
			exp: &spqrparser.Show{
				Cmd: spqrparser.ClientsStr,
				Where: &lyx.AExprOp{
					Op: "or",
					Left: &lyx.AExprOp{
						Op: "=",
						Left: &lyx.ColumnRef{
							ColName: "user",
						},
						Right: &lyx.AExprSConst{
							Value: "usr1",
						},
					},
					Right: &lyx.AExprOp{

						Op: "=",
						Left: &lyx.ColumnRef{
							ColName: "dbname",
						},
						Right: &lyx.AExprSConst{
							Value: "db1",
						},
					},
				},
				GroupBy: spqrparser.GroupByClauseEmpty{},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestGroupBy(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query  string
		errmsg string
		exp    spqrparser.Statement
		err    error
	}

	for _, tt := range []tcase{
		{
			query: "SHOW backend_connections GROUP BY hostname;",
			exp: &spqrparser.Show{
				Cmd: spqrparser.BackendConnectionsStr,

				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupBy{Col: []*lyx.ColumnRef{{ColName: "hostname"}}},
			},
			err: nil,
		},
		{
			query: "SHOW backend_connections GROUP BY user, dbname",
			exp: &spqrparser.Show{
				Cmd:     spqrparser.BackendConnectionsStr,
				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupBy{Col: []*lyx.ColumnRef{{ColName: "user"}, {ColName: "dbname"}}},
			},
			err: nil,
		},
		{
			query:  "SHOW backend_connections GROUP BY ",
			exp:    nil,
			errmsg: "syntax error",
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.errmsg != "" {
			assert.ErrorContains(err, tt.errmsg, tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestOrderBy(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "SHOW backend_connections ORDER BY hostname;",
			exp: &spqrparser.Show{
				Cmd: spqrparser.BackendConnectionsStr,

				Where:   &lyx.AExprEmpty{},
				GroupBy: spqrparser.GroupByClauseEmpty{},
				Order: &lyx.SortBy{
					Node:      &lyx.ColumnRef{ColName: "hostname"},
					SortbyDir: lyx.SORTBY_DEFAULT,
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestRedistribute(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   -1,
				Check:       true,
				Apply:       true,
			},
			err: nil,
		},

		{
			query: "REDISTRIBUTE KEY RANGE k0 TO sh3 task group zid;",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "k0",
				DestShardID: "sh3",
				BatchSize:   -1,
				Check:       true,
				Apply:       true,
				Id:          "zid",
			},
			err: nil,
		},

		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2 BATCH SIZE 500",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   500,
				Check:       true,
				Apply:       true,
			},
			err: nil,
		},
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2 BATCH SIZE 500 NOWAIT",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   500,
				Check:       false,
				NoWait:      true,
				Apply:       true,
			},
			err: nil,
		},
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2 BATCH SIZE -1",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   -1,
				Check:       true,
				Apply:       true,
			},
			err: nil,
		},
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2 CHECK",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   -1,
				Check:       true,
				Apply:       false,
			},
			err: nil,
		},
		{
			query: "REDISTRIBUTE KEY RANGE kr1 TO sh2 APPLY",
			exp: &spqrparser.RedistributeKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				BatchSize:   -1,
				Check:       false,
				Apply:       true,
			},
			err: nil,
		},
		{
			query: "REDISTRIBUTE KEY RANGE ALL TO sh2",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "REBALANCE DISTRIBUTION ds1",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"*"},
				BatchSize: -1,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 USING ALL SHARDS",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"*"},
				BatchSize: -1,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 USING SHARDS sh1, sh2",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"sh1", "sh2"},
				BatchSize: -1,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 BATCH SIZE 256",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"*"},
				BatchSize: 256,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 USING ALL SHARDS BATCH SIZE 64",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"*"},
				BatchSize: 64,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 USING SHARDS sh1, sh2 BATCH SIZE 512",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"sh1", "sh2"},
				BatchSize: 512,
			},
			err: nil,
		},
		{
			query: "STOP REBALANCE",
			exp:   &spqrparser.StopRebalance{},
			err:   nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 CHECK",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"*"},
				BatchSize: -1,
				DryRun:    true,
			},
			err: nil,
		},
		{
			query: "REBALANCE DISTRIBUTION ds1 USING SHARDS sh1, sh2 BATCH SIZE 512 CHECK",
			exp: &spqrparser.RebalanceDistribution{
				Distribution: &spqrparser.DistributionSelector{
					ID: "ds1",
				},
				Shards:    []string{"sh1", "sh2"},
				BatchSize: 512,
				DryRun:    true,
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if err != nil {
			assert.ErrorContains(err, tt.err.Error())
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestMoveKeyRange(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "MOVE KEY RANGE kr1 TO sh2",
			exp: &spqrparser.MoveKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
			},
			err: nil,
		},
		{
			query: "MOVE KEY RANGE ALL TO sh2",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "MOVE KEY RANGE kr1 TO sh2 META ONLY",
			exp: &spqrparser.MoveKeyRange{
				KeyRangeID:  "kr1",
				DestShardID: "sh2",
				MetaOnly:    true,
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.ErrorContains(err, tt.err.Error())
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestKeyRange(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE KEY RANGE krid1 FROM 1 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{2, 0, 0, 0, 0, 0, 0, 0, 0, 0},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid1 FROM 1 ROUTE TO 'sh-1' FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh-1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{2, 0, 0, 0, 0, 0, 0, 0, 0, 0},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid1 FROM -10 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{0x13, 0, 0, 0, 0, 0, 0, 0, 0, 0},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid1 FROM -20 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{0x27, 0, 0, 0, 0, 0, 0, 0, 0, 0},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid2 FROM 4611686018427387904 ROUTE TO sh2 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh2",
					KeyRangeID: "krid2",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{128, 128, 128, 128, 128, 128, 128, 128, 128, 1},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid2 FROM '88888888-8888-8888-8888-888888888889' ROUTE TO sh2 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh2",
					KeyRangeID: "krid2",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							[]byte("88888888-8888-8888-8888-888888888889"),
						},
					},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGE krid1 FROM 0, 'a' ROUTE TO sh1 FOR DISTRIBUTION ds1;`,

			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
							[]byte("a"),
						},
					},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGES FOR DISTRIBUTION ds1 USING SHARDS shard1, shard2, shard3;
			`,
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangesForDistributionDefinition{
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					Shards: []string{"shard1", "shard2", "shard3"},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGES FOR DISTRIBUTION ds1 BETWEEN 0 AND 1000 USING SHARDS shard1, shard2, shard3;
			`,
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangesForDistributionDefinition{
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					Shards: []string{"shard1", "shard2", "shard3"},
					DataKeyRange: &spqrparser.CustomDistributionRange{
						LowerBound: &spqrparser.KeyRangeBound{Pivots: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}},
						UpperBound: &spqrparser.KeyRangeBound{Pivots: [][]byte{{0xD0, 0x0F, 0, 0, 0, 0, 0, 0, 0, 0}}},
					},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGES FOR DISTRIBUTION ds1 USING ALL SHARDS;
			`,
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangesForDistributionDefinition{
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					Shards: []string{"*"},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGES FOR DISTRIBUTION ds1;
			`,
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangesForDistributionDefinition{
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					Shards: []string{"*"},
				},
			},
			err: nil,
		},

		{
			query: `
			CREATE KEY RANGES FOR DISTRIBUTION ds1 BETWEEN 0 AND 1000 USING ALL SHARDS;
			`,
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangesForDistributionDefinition{
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					Shards: []string{"*"},
					DataKeyRange: &spqrparser.CustomDistributionRange{
						LowerBound: &spqrparser.KeyRangeBound{Pivots: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}},
						UpperBound: &spqrparser.KeyRangeBound{Pivots: [][]byte{{0xD0, 0x0F, 0, 0, 0, 0, 0, 0, 0, 0}}},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE KEY RANGE krid1 FROM 1 TO 10 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}
	}
}

func TestRegisterRouter(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: `REGISTER ROUTER r1 ADDRESS "someRandomHost:1234"`,
			exp: &spqrparser.RegisterRouter{
				ID:   "r1",
				Addr: "someRandomHost:1234",
			},
		},
		{
			query: `REGISTER ROUTER 'r-1' ADDRESS "someRandomHost:1234"`,
			exp: &spqrparser.RegisterRouter{
				ID:   "r-1",
				Addr: "someRandomHost:1234",
			},
		},
		{
			query: `REGISTER ROUTER r1 ADDRESS 'az-host:1234'`,
			exp: &spqrparser.RegisterRouter{
				ID:   "r1",
				Addr: "az-host:1234",
			},
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}

}

func TestKeyRangeBordersSuccess(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE KEY RANGE krid1 FROM 9223372036854775807 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{254, 255, 255, 255, 255, 255, 255, 255, 255, 1},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE KEY RANGE krid1 FROM -9223372036854775808 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					ShardID:    "sh1",
					KeyRangeID: "krid1",
					Distribution: &spqrparser.DistributionSelector{
						ID: "ds1",
					},
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{
							{255, 255, 255, 255, 255, 255, 255, 255, 255, 1},
						},
					},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestKeyRangeBordersFail(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE KEY RANGE krid1 FROM 9223372036854775809 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp:   nil,
			err:   fmt.Errorf(spqrparser.SIGNED_INT_RANGE_ERROR),
		},
		{
			query: "CREATE KEY RANGE krid1 FROM -9223372036854775809 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp:   nil,
			err:   fmt.Errorf(spqrparser.SIGNED_INT_RANGE_ERROR),
		},
		{
			query: "CREATE KEY RANGE krid1 FROM 92233720368547758099999999 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "CREATE KEY RANGE krid1 FROM -9223372036854775809999999 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}
	}
}

func TestSplitKeyRange(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "SPLIT KEY RANGE krid3 FROM krid1 BY 5;",
			exp: &spqrparser.SplitKeyRange{
				Border: &spqrparser.KeyRangeBound{
					Pivots: [][]byte{
						{10, 0, 0, 0, 0, 0, 0, 0, 0, 0},
					},
				},
				KeyRangeFromID: "krid1",
				KeyRangeID:     "krid3",
			},
			err: nil,
		},
		{
			query: "SPLIT KEY RANGE ALL FROM krid1 BY 5;",
			err:   fmt.Errorf("syntax error"),
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.ErrorContains(err, tt.err.Error())
		} else {

			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestUniteKeyRange(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "UNITE KEY RANGE k1 WITH k2;",
			exp: &spqrparser.UniteKeyRange{
				KeyRangeIDL: "k1",
				KeyRangeIDR: "k2",
			},
			err: nil,
		},
		{
			query: "UNITE KEY RANGE ALL WITH k2;",

			err: fmt.Errorf("syntax error"),
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.ErrorContains(err, tt.err.Error())
		} else {

			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestAttachTable(t *testing.T) {

	assert := assert.New(t)

	tmp, err := spqrparser.Parse("ATTACH TABLE t TO DISTRIBUTION ds1;")
	assert.Error(err)
	var exp []spqrparser.Statement
	assert.Equal(exp, tmp, "query %s", "ATTACH TABLE t TO DISTRIBUTION ds1;")
}

func TestAlter(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "ALTER SYSTEM RESTART",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					Restart: true,
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM ROTATE ",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					RotateLog: true,
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM REBOOTSTRAP",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					Rebootstrap: true,
				},
			},
			err: nil,
		},

		{
			query: "ALTER SYSTEM RELOAD",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					Reload: true,
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM SET kek = 'on'",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					SetGUC:   "kek",
					SetValue: "on",
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM SET __spqr__maintain_params = 'true'",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					SetGUC:   "__spqr__maintain_params",
					SetValue: "true",
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM SET __spqr__maintain_params TO 'true'",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					SetGUC:   "__spqr__maintain_params",
					SetValue: "true",
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM SET __spqr__maintain_params TO 'on'",
			exp: &spqrparser.Alter{
				Element: &spqrparser.System{
					SetGUC:   "__spqr__maintain_params",
					SetValue: "on",
				},
			},
			err: nil,
		},
		{
			query: "ALTER SYSTEM MIGRATION SET init = abc123;",
			exp:   &spqrparser.Alter{Element: &spqrparser.AlterSystemMigration{Name: "init", Value: "abc123"}},
		},
		{
			query: "ALTER SYSTEM MIGRATION SET 'MixedCase' TO 'sha256:abc';",
			exp:   &spqrparser.Alter{Element: &spqrparser.AlterSystemMigration{Name: "MixedCase", Value: "sha256:abc"}},
		},
		{
			query: "ALTER SYSTEM MIGRATION RESET init;",
			exp:   &spqrparser.Alter{Element: &spqrparser.AlterSystemMigration{Name: "init", Reset: true}},
		},
		{
			query: "ALTER SYSTEM MIGRATION RESET 'MixedCase'",
			exp:   &spqrparser.Alter{Element: &spqrparser.AlterSystemMigration{Name: "MixedCase", Reset: true}},
		},
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTED RELATION t DISTRIBUTION KEY id IN ds1;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE RELATION t (id) IN ds1;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE RELATION sh.t (id) IN ds1;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t", SchemaName: "sh"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE RELATION t (id);",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "default"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE DISTRIBUTED RELATION t (id) IN ds1;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE DISTRIBUTED RELATION t (MURMUR [id1 INT HASH, id2 VARCHAR HASH]);",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "default"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										HashFunction: "murmur",
										Expr: []spqrparser.TypedColRef{
											{
												Column: "id1",
												Type:   "uinteger",
											},
											{
												Column: "id2",
												Type:   "varchar hashed",
											},
										},
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "CREATE DISTRIBUTED RELATION 'ss' (uid HASH MURMUR) IN dd;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "dd"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "ss"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column:       "uid",
										HashFunction: "murmur",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: `CREATE DISTRIBUTED RELATION "ss" (uid HASH MURMUR) IN dd;`,
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "dd"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "ss"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column:       "uid",
										HashFunction: "murmur",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id1, id2;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
									{
										Column: "id2",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t (id1, id2);",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
									{
										Column: "id2",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id1, id2 HASH FUNCTION murmur;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
									{
										Column:       "id2",
										HashFunction: "murmur",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t (id1, id2 HASH FUNCTION murmur);",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
									{
										Column:       "id2",
										HashFunction: "murmur",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: `
		ALTER DISTRIBUTION 
			ds1 
		ATTACH
			RELATION t DISTRIBUTION KEY id1, id2 HASH FUNCTION murmur
			RELATION t2 DISTRIBUTION KEY xd1, xd2 HASH FUNCTION city
			`,
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
									{
										Column:       "id2",
										HashFunction: "murmur",
									},
								},
							},
							{
								Relation: &rfqn.RelationFQN{RelationName: "t2"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "xd1",
									},
									{
										Column:       "xd2",
										HashFunction: "city",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},

		{
			query: "ALTER DISTRIBUTION ds1 DETACH RELATION t;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.DetachRelation{
						RelationName: &rfqn.RelationFQN{RelationName: "t"},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 DETACH RELATION schema1.t;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.DetachRelation{
						RelationName: &rfqn.RelationFQN{RelationName: "t", SchemaName: "schema1"},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id1 AUTO INCREMENT id1, id2;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
								},
								AutoIncrementEntries: []*spqrparser.AutoIncrementEntry{
									{
										Column: "id1",
									},
									{
										Column: "id2",
									},
								},
							},
						},
					},
				},
			},
		},
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id1 AUTO INCREMENT id1 START 123, id2 START 321;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation: &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id1",
									},
								},
								AutoIncrementEntries: []*spqrparser.AutoIncrementEntry{
									{
										Column: "id1",
										Start:  123,
									},
									{
										Column: "id2",
										Start:  321,
									},
								},
							},
						},
					},
				},
			},
		},
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION test.t DISTRIBUTION KEY id;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{

								Relation: &rfqn.RelationFQN{RelationName: "t", SchemaName: "test"},

								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 ALTER RELATION t DISTRIBUTION KEY id;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AlterRelationV2{
						RelationName: &rfqn.RelationFQN{
							RelationName: "t",
						},
						Element: &spqrparser.AlterRelationDistributionKey{
							DistributionKey: []spqrparser.DistributionKeyEntry{
								{
									Column: "id",
								},
							},
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 ALTER RELATION t SCHEMA test;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AlterRelationV2{
						RelationName: &rfqn.RelationFQN{
							RelationName: "t",
						},
						Element: &spqrparser.AlterRelationSchema{
							SchemaName: "test",
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION ds1 ALTER RELATION t RENAME DISTRIBUTION COLUMN old_col TO new_col;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AlterRelationV2{
						RelationName: &rfqn.RelationFQN{
							RelationName: "t",
						},
						Element: &spqrparser.RenameDistributionColumn{
							OldName: "old_col",
							NewName: "new_col",
						},
					},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestDistribution(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE DISTRIBUTION error COLUMN TYPES integer;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID:       "error",
					ColTypes: []string{"integer"},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES integer;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						"integer",
					},
				},
			},
			err: nil,
		},

		/* modern variant */
		{
			query: "CREATE DISTRIBUTION db1 (integer);",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						"integer",
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES varchar hash;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						qdb.ColumnTypeVarcharHashed,
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES uuid hash;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						qdb.ColumnTypeUUIDHashed,
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES varchar, varchar;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						"varchar",
						"varchar",
					},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestReferenceRelation(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{

		{
			query: "CREATE REFERENCE TABLE xtab",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE TABLE xtab",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE RELATION xtab ON sh1, sh2, sh3",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
					ShardIDs: []string{"sh1", "sh2", "sh3"},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE RELATION xtab ON SHARDS sh1, sh2, sh3",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
					ShardIDs: []string{"sh1", "sh2", "sh3"},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE TABLE xtab AUTO INCREMENT id",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
					AutoIncrementEntries: []*spqrparser.AutoIncrementEntry{
						{
							Column: "id",
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE TABLE xtab AUTO INCREMENT id START 42",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
					AutoIncrementEntries: []*spqrparser.AutoIncrementEntry{
						{
							Column: "id",
							Start:  42,
						},
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE REFERENCE TABLE xtab AUTO INCREMENT id1 START 42, id2 START 43",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName: &rfqn.RelationFQN{
						RelationName: "xtab",
					},
					AutoIncrementEntries: []*spqrparser.AutoIncrementEntry{
						{
							Column: "id1",
							Start:  42,
						},
						{
							Column: "id2",
							Start:  43,
						},
					},
				},
			},
			err: nil,
		},
		{
			query: `DROP REFERENCE RELATION r1`,
			exp: &spqrparser.Drop{
				Element: &spqrparser.ReferenceRelationSelector{
					ID: "r1",
				},
			},
		},
		{
			query: `DROP REFERENCE TABLE r1`,
			exp: &spqrparser.Drop{
				Element: &spqrparser.ReferenceRelationSelector{
					ID: "r1",
				},
			},
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES varchar hash;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						"varchar hashed",
					},
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION db1 COLUMN TYPES varchar, varchar;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "db1",
					ColTypes: []string{
						"varchar",
						"varchar",
					},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestShard(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: `CREATE SHARD sh1 OPTIONS (HOST 'localhost:6432');`,
			exp: &spqrparser.Create{
				Element: &spqrparser.ShardDefinition{
					Id: "sh1",
					Options: []spqrparser.GenericOption{
						{Name: "host", Arg: "localhost:6432"},
					},
				},
			},
			err: nil,
		},
		{
			query: `CREATE SHARD sh1 OPTIONS (HOST 'localhost:6432', HOST 'other_hosts:6432');`,
			exp: &spqrparser.Create{
				Element: &spqrparser.ShardDefinition{
					Id: "sh1",
					Options: []spqrparser.GenericOption{
						{Name: "host", Arg: "localhost:6432"},
						{Name: "host", Arg: "other_hosts:6432"},
					},
				},
			},
			err: nil,
		},
		{
			query: `CREATE SHARD sh1 OPTIONS (HOST 'localhost:6432', HOST 'other_hosts:6432') FORCE;`,
			exp: &spqrparser.Create{
				Element: &spqrparser.ShardDefinition{
					Id: "sh1",
					Options: []spqrparser.GenericOption{
						{Name: "host", Arg: "localhost:6432"},
						{Name: "host", Arg: "other_hosts:6432"},
					},
					Force: true,
				},
			},
			err: nil,
		},
		{
			query: "DROP SHARD sh1;",
			exp: &spqrparser.Drop{
				Element: &spqrparser.ShardSelector{
					ID: "sh1",
				},
			},
			err: nil,
		},
		{
			query: `CREATE SHARD sh1 OPTIONS (HOST "host1:6432", SSLMODE 'verify-full', CERT_FILE '/cert.pem', KEY_FILE '/key.pem', ROOT_CERT_FILE '/ca.pem');`,
			exp: &spqrparser.Create{
				Element: &spqrparser.ShardDefinition{
					Id: "sh1",
					Options: []spqrparser.GenericOption{
						{Name: "host", Arg: "host1:6432"},
						{Name: "sslmode", Arg: "verify-full"},
						{Name: "cert_file", Arg: "/cert.pem"},
						{Name: "key_file", Arg: "/key.pem"},
						{Name: "root_cert_file", Arg: "/ca.pem"},
					},
				},
			},
			err: nil,
		},
		{
			query: `CREATE SHARD sh1 OPTIONS (HOST "host1:6432", SSLMODE 'verify-full', CERT_FILE '/cert.pem', KEY_FILE '/key.pem', ROOT_CERT_FILE '/ca.pem') CHECK;`,
			exp: &spqrparser.Create{
				Element: &spqrparser.ShardDefinition{
					Id: "sh1",
					Options: []spqrparser.GenericOption{
						{Name: "host", Arg: "host1:6432"},
						{Name: "sslmode", Arg: "verify-full"},
						{Name: "cert_file", Arg: "/cert.pem"},
						{Name: "key_file", Arg: "/key.pem"},
						{Name: "root_cert_file", Arg: "/ca.pem"},
					},
					DryRun: true,
				},
			},
			err: nil,
		},
		{
			query: "ALTER SHARD sh2 OPTIONS (ADD HOST 'host:6432', DROP HOST 'localhost:6432', ADD SSLMODE 'verify-full', SET KEY_FILE '/key.pem', DROP ROOT_CERT_FILE, CERT_FILE '/cert.pem');",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterShard{
					Shard: &spqrparser.ShardSelector{ID: "sh2"},
					Element: &spqrparser.AlterShardOptions{
						Options: []spqrparser.GenericOption{
							{Name: "host", Arg: "host:6432", Action: spqrparser.OptionActionAdd},
							{Name: "host", Arg: "localhost:6432", Action: spqrparser.OptionActionDrop},
							{Name: "sslmode", Arg: "verify-full", Action: spqrparser.OptionActionAdd},
							{Name: "key_file", Arg: "/key.pem", Action: spqrparser.OptionActionSet},
							{Name: "root_cert_file", Action: spqrparser.OptionActionDrop},
							{Name: "cert_file", Arg: "/cert.pem", Action: spqrparser.OptionActionUnspecified},
						},
					},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestRefresh(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	/*  */
	for _, tt := range []tcase{
		{
			query: "INVALIDATE CACHE",
			exp: &spqrparser.Invalidate{
				Target: spqrparser.SchemaCacheInvalidateTarget,
			},
			err: nil,
		},
		{
			query: "INVALIDATE SCHEMA CACHE",
			exp: &spqrparser.Invalidate{
				Target: spqrparser.SchemaCacheInvalidateTarget,
			},
			err: nil,
		},
		{
			query: "INVALIDATE BACKENDS",
			exp: &spqrparser.Invalidate{
				Target: spqrparser.BackendConnectionsInvalidateTarget,
			},
			err: nil,
		},
		{
			query: "INVALIDATE STALE CLIENTs",
			exp: &spqrparser.Invalidate{
				Target: spqrparser.StaleClientsInvalidateTarget,
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestSyncReferenceTable(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "SYNC REFERENCE TABLES ON sh1",
			exp: &spqrparser.SyncReferenceTables{
				ShardID: "sh1",
			},
			err: nil,
		},
		{
			query: "SYNC REFERENCE TABLE ref_tt ON sh1",
			exp: &spqrparser.SyncReferenceTables{
				ShardID:          "sh1",
				RelationSelector: &rfqn.RelationFQN{RelationName: "ref_tt"},
			},
			err: nil,
		},
		{
			query: "SYNC REFERENCE TABLE my_schema.ref_tt ON sh1",
			exp: &spqrparser.SyncReferenceTables{
				ShardID:          "sh1",
				RelationSelector: &rfqn.RelationFQN{SchemaName: "my_schema", RelationName: "ref_tt"},
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestRetryMoveTaskGroup(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "RETRY MOVE TASK GROUP",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "RETRY TASK GROUP",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "RETRY MOVE TASK GROUP tg_id",
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "tg_id"},
			err:   nil,
		},
		{
			query: "RETRY TASK GROUP tg_id",
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "tg_id"},
			err:   nil,
		},
		{
			query: "RETRY TASK GROUP tg_id NOWAIT",
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "tg_id", NoWait: true},
			err:   nil,
		},
		{
			query: "RETRY TASK GROUP tg_id NOWAIT",
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "tg_id", NoWait: true},
			err:   nil,
		},
		{
			query: "RETRY TASK GROUP ALL NOWAIT",
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "*", NoWait: true},
			err:   nil,
		},
		{
			query: `RETRY TASK GROUP "*" NOWAIT`,
			exp:   &spqrparser.RetryMoveTaskGroup{ID: "*", NoWait: true},
			err:   nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.Error(err, "query %s", tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestStopMoveTaskGroup(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "STOP MOVE TASK GROUP",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "STOP TASK GROUP",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "STOP MOVE TASK GROUP tg_id",
			exp:   &spqrparser.StopMoveTaskGroup{ID: "tg_id"},
			err:   nil,
		},
		{
			query: "STOP MOVE TASK GROUP tg_id immediate",
			exp:   &spqrparser.StopMoveTaskGroup{ID: "tg_id", Immediate: true},
			err:   nil,
		},
		{
			query: "STOP TASK GROUP tg_id",
			exp:   &spqrparser.StopMoveTaskGroup{ID: "tg_id"},
			err:   nil,
		},
		{
			query: "STOP TASK GROUP ALL",
			exp:   &spqrparser.StopMoveTaskGroup{ID: `*`},
			err:   nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.Error(err, "query %s", tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestDropTaskGroup(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "DROP MOVE TASK GROUP",
			exp: &spqrparser.Drop{
				Element: &spqrparser.MoveTaskSelector{
					ID: `group`,
				},
				CascadeDelete: false,
			},
			err: nil,
		},
		{
			query: "DROP MOVE TASK mt_id",
			exp: &spqrparser.Drop{
				Element: &spqrparser.MoveTaskSelector{
					ID: `mt_id`,
				},
				CascadeDelete: false,
			},
			err: nil,
		},
		{
			query: "DROP MOVE TASK mt_id CASCADE",
			exp: &spqrparser.Drop{
				Element: &spqrparser.MoveTaskSelector{
					ID: `mt_id`,
				},
				CascadeDelete: true,
			},
			err: nil,
		},
		{
			query: "DROP TASK GROUP",
			exp:   nil,
			err:   fmt.Errorf("syntax error"),
		},
		{
			query: "DROP TASK GROUP tg_id",
			exp: &spqrparser.Drop{
				Element: &spqrparser.TaskGroupSelector{
					ID: `tg_id`,
				},
			},
			err: nil,
		},
		{
			query: "DROP TASK GROUP tg_id CASCADE",
			exp: &spqrparser.Drop{
				Element: &spqrparser.TaskGroupSelector{
					ID: `tg_id`,
				},
				CascadeDelete: true,
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err != nil {
			assert.Error(err, "query %s", tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		}
	}
}

func TestDistributionDefaultShard(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE DISTRIBUTION ds1 DEFAULT SHARD shard1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID:           "ds1",
					DefaultShard: "shard1",
				},
			},
			err: nil,
		},
		{
			query: "CREATE DISTRIBUTION ds1 COLUMN TYPES integer DEFAULT SHARD shard1;",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID: "ds1",
					ColTypes: []string{
						"integer",
					},
					DefaultShard: "shard1",
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION distr1 ADD DEFAULT SHARD sh1;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "distr1"},
					Element: &spqrparser.AlterDefaultShard{
						Shard: "sh1",
					},
				},
			},
			err: nil,
		},
		{
			query: "ALTER DISTRIBUTION distr1 DROP DEFAULT SHARD;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "distr1"},
					Element:      &spqrparser.DropDefaultShard{},
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestRelationQualifiedName(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "ALTER DISTRIBUTION ds1 ATTACH RELATION sch1.table1 DISTRIBUTION KEY id;",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds1"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{

								Relation: &rfqn.RelationFQN{RelationName: "table1", SchemaName: "sch1"},

								DistributionKey: []spqrparser.DistributionKeyEntry{
									{
										Column: "id",
									},
								},
							},
						},
					},
				},
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestKill(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "kill client 824636929312;",
			exp: &spqrparser.Kill{
				Cmd:    spqrparser.ClientStr,
				Target: 824636929312,
			},
			err: nil,
		},

		{
			query: "kill task t1;",
			exp: &spqrparser.Kill{
				Cmd:      spqrparser.TaskStr,
				Target:   0,
				TargetID: "t1",
			},
			err: nil,
		},

		{
			query: "	kill task 'f8e1b59c-0e4a-4059-92ed-2afedf7a9e2b'",
			exp: &spqrparser.Kill{
				Cmd:      spqrparser.TaskStr,
				Target:   0,
				TargetID: "f8e1b59c-0e4a-4059-92ed-2afedf7a9e2b",
			},
			err: nil,
		},

		{
			query: `kill client "824636929312";`,
			exp: &spqrparser.Kill{
				Cmd:      spqrparser.ClientStr,
				Target:   0,
				TargetID: "824636929312",
			},
			err: nil,
		},

		{
			query: "kill backend 824636929313;",
			exp: &spqrparser.Kill{
				Cmd:    spqrparser.BackendStr,
				Target: 824636929313,
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestICP(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "attach control point p1",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: true,
				A: &spqrparser.ICPointAction{
					Act: "panic",
				},
			},
			err: nil,
		},
		{
			query: "attach control point p1 sleep 10 seconds",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: true,
				A: &spqrparser.ICPointAction{
					Act: "sleep",

					Timeout: time.Duration(10 * time.Second),
				},
			},
			err: nil,
		},
		{
			query: "attach control point p1 sleep",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: true,
				A: &spqrparser.ICPointAction{
					Act:     "sleep",
					Timeout: time.Duration(1 * time.Minute),
				},
			},
			err: nil,
		},
		{
			query: "attach control point p1 wait",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: true,
				A: &spqrparser.ICPointAction{
					Act: "wait",
				},
			},
			err: nil,
		},
		{
			query: "attach control point p1 panic",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: true,
				A: &spqrparser.ICPointAction{
					Act: "panic",
				},
			},
			err: nil,
		},
		{
			query: "detach control point p1",
			exp: &spqrparser.InstanceControlPoint{
				Name:   "p1",
				Enable: false,
			},
			err: nil,
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestUniqueIndex(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "CREATE UNIQUE INDEX ui1 ON t COLUMNS (id integer)",
			exp: &spqrparser.Create{
				Element: &spqrparser.UniqueIndexDefinition{
					ID: "ui1",
					TableName: &rfqn.RelationFQN{
						RelationName: "t",
					},
					Columns: []spqrparser.TypedColRef{{Column: "id", Type: "integer"}},
				},
			},
			err: nil,
		},
		{
			query: "CREATE UNIQUE INDEX ui1 ON t COLUMNS ( id1 integer, id2 varchar )",
			exp: &spqrparser.Create{
				Element: &spqrparser.UniqueIndexDefinition{
					ID: "ui1",
					TableName: &rfqn.RelationFQN{
						RelationName: "t",
					},
					Columns: []spqrparser.TypedColRef{{Column: "id1", Type: "integer"}, {Column: "id2", Type: "varchar"}},
				},
			},
			err: nil,
		},
		{
			query: "DROP UNIQUE INDEX ui1",
			exp: &spqrparser.Drop{
				Element: &spqrparser.UniqueIndexSelector{
					ID: "ui1",
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestRedistributeTasks(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "DROP REDISTRIBUTE TASK \"rt1\"",
			exp: &spqrparser.Drop{
				Element: &spqrparser.RedistributeTaskSelector{
					ID: "rt1",
				},
			},
			err: nil,
		},
		{
			query: "DROP REDISTRIBUTE TASK ALL",
			exp: &spqrparser.Drop{
				Element: &spqrparser.RedistributeTaskSelector{
					ID: "*",
				},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestGrant(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "GRANT create on distribution d to user1",
			exp: &spqrparser.GrantStmt{
				IsGrant: true,
				Privileges: []spqrparser.Privilege{
					spqrparser.Privilege("create"),
				},
				Objtype: "distribution",
				Objects: []*rfqn.RelationFQN{
					{
						RelationName: "d",
					}},
				Grantees: []string{"user1"},
			},
			err: nil,
		},
		{
			query: "GRANT usage on distribution d to user1",
			exp: &spqrparser.GrantStmt{
				IsGrant: true,
				Privileges: []spqrparser.Privilege{
					spqrparser.Privilege("usage"),
				},
				Objtype: "distribution",
				Objects: []*rfqn.RelationFQN{
					{
						RelationName: "d",
					}},
				Grantees: []string{"user1"},
			},
			err: nil,
		},
		{
			query: "GRANT usage, create on distribution d to user1",
			exp: &spqrparser.GrantStmt{
				IsGrant: true,
				Privileges: []spqrparser.Privilege{
					spqrparser.Privilege("usage"), spqrparser.Privilege("create"),
				},
				Objtype: "distribution",
				Objects: []*rfqn.RelationFQN{
					{
						RelationName: "d",
					}},
				Grantees: []string{"user1"},
			},
			err: nil,
		},
		{
			query: "GRANT usage, create on relation r1, r2 to user1, user2",
			exp: &spqrparser.GrantStmt{
				IsGrant: true,
				Privileges: []spqrparser.Privilege{
					spqrparser.Privilege("usage"), spqrparser.Privilege("create"),
				},
				Objtype: "table",
				Objects: []*rfqn.RelationFQN{
					{
						RelationName: "r1",
					},
					{
						RelationName: "r2",
					}},
				Grantees: []string{"user1", "user2"},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}

func TestTableKeywordForRelation(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		relationQuery string
		tableQuery    string
	}

	for _, tt := range []tcase{
		{
			relationQuery: "ALTER DISTRIBUTION ds1 ATTACH RELATION t DISTRIBUTION KEY id;",
			tableQuery:    "ALTER DISTRIBUTION ds1 ATTACH TABLE t DISTRIBUTION KEY id;",
		},
		{
			relationQuery: "ALTER DISTRIBUTION ds1 DETACH RELATION t;",
			tableQuery:    "ALTER DISTRIBUTION ds1 DETACH TABLE t;",
		},
		{
			relationQuery: "ALTER DISTRIBUTION ds1 ALTER RELATION t DISTRIBUTION KEY id;",
			tableQuery:    "ALTER DISTRIBUTION ds1 ALTER TABLE t DISTRIBUTION KEY id;",
		},
		{
			relationQuery: "CREATE RELATION t (id) IN ds1;",
			tableQuery:    "CREATE TABLE t (id) IN ds1;",
		},
	} {

		relationStmt, err := spqrparser.Parse(tt.relationQuery)

		assert.NoError(err, "query %s", tt.relationQuery)

		tableStmt, err := spqrparser.Parse(tt.tableQuery)

		assert.NoError(err, "query %s", tt.tableQuery)

		assert.Equal(relationStmt, tableStmt, "table query %s should parse like relation query %s", tt.tableQuery, tt.relationQuery)
	}
}

func TestADDDeprecation(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query      string
		shouldFail bool
		errMsg     string
	}

	for _, tt := range []tcase{
		{
			query:      "ADD KEY RANGE krid1 FROM 1 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			shouldFail: true,
			errMsg:     "ADD KEY RANGE is deprecated, use CREATE KEY RANGE instead",
		},
		{
			query:      "ADD SHARD sh1 OPTIONS (HOST 'localhost:5432');",
			shouldFail: true,
			errMsg:     "ADD SHARD is deprecated, use CREATE SHARD instead",
		},
		{
			query:      "ADD DISTRIBUTION ds1 COLUMN TYPES integer;",
			shouldFail: true,
			errMsg:     "ADD DISTRIBUTION is deprecated, use CREATE DISTRIBUTION instead",
		},
		{
			query:      "CREATE KEY RANGE krid1 FROM 1 ROUTE TO sh1 FOR DISTRIBUTION ds1;",
			shouldFail: false,
			errMsg:     "",
		},
		{
			query:      "CREATE SHARD sh1 OPTIONS (HOST 'localhost:5432');",
			shouldFail: false,
			errMsg:     "",
		},
		{
			query:      "CREATE DISTRIBUTION ds1 COLUMN TYPES integer;",
			shouldFail: false,
			errMsg:     "",
		},
		{
			query:      "ALTER DISTRIBUTION ds1 ADD DEFAULT SHARD sh1;",
			shouldFail: false,
			errMsg:     "",
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.shouldFail {
			assert.Error(err, "query %s should fail", tt.query)
			assert.ErrorContains(err, tt.errMsg, "query %s", tt.query)
			assert.Nil(tmp, "query %s should return nil", tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)
			assert.NotNil(tmp, "query %s should return result", tt.query)
		}
	}
}

func TestRename(t *testing.T) {

	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	for _, tt := range []tcase{
		{
			query: "RENAME KEY RANGE kr1 TO kr_new",

			exp: &spqrparser.Rename{
				Element: &spqrparser.KeyRangeSelector{
					KeyRangeID: "kr1",
				},
				NewID: "kr_new",
			},
			err: nil,
		},
		{
			query: "RENAME KEY RANGE ALL TO kr_new",
			err:   fmt.Errorf("syntax error"),
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}
	}
}

func TestCall(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
		err   error
	}

	val1 := make([]byte, 10)
	binary.PutVarint(val1, 1)

	for _, tt := range []tcase{
		{
			query: "CALL f(1, asd)",

			exp: &spqrparser.Call{
				FuncName: "f",
				Args: []string{
					string(val1),
					"asd",
				},
			},
			err: nil,
		},
		{
			query: "CALL no_args()",

			exp: &spqrparser.Call{
				FuncName: "no_args",
				Args:     []string{},
			},
			err: nil,
		},
	} {

		tmp, err := spqrparser.Parse(tt.query)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}
	}
}

// TestIdempotentDDLFlags checks that the optional IF [NOT] EXISTS flags are
// parsed into the AST for every command that supports them, and that omitting
// the flag preserves the previous (flag-less) behaviour.
func TestIdempotentDDLFlags(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   spqrparser.Statement
	}

	for _, tt := range []tcase{
		{
			query: "CREATE DISTRIBUTION IF NOT EXISTS ds COLUMN TYPES varchar",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID:          "ds",
					ColTypes:    []string{"varchar"},
					IfNotExists: true,
				},
			},
		},
		{
			query: "CREATE DISTRIBUTION ds COLUMN TYPES varchar",
			exp: &spqrparser.Create{
				Element: &spqrparser.DistributionDefinition{
					ID:       "ds",
					ColTypes: []string{"varchar"},
				},
			},
		},
		{
			query: "DROP DISTRIBUTION IF EXISTS ds",
			exp: &spqrparser.Drop{
				Element:  &spqrparser.DistributionSelector{ID: "ds"},
				IfExists: true,
			},
		},
		{
			query: "DROP DISTRIBUTION IF EXISTS ds CASCADE",
			exp: &spqrparser.Drop{
				Element:       &spqrparser.DistributionSelector{ID: "ds"},
				CascadeDelete: true,
				IfExists:      true,
			},
		},
		{
			query: "DROP DISTRIBUTION ds",
			exp: &spqrparser.Drop{
				Element: &spqrparser.DistributionSelector{ID: "ds"},
			},
		},
		{
			query: "CREATE KEY RANGE IF NOT EXISTS kr1 FROM 1 ROUTE TO sh1 FOR DISTRIBUTION ds",
			exp: &spqrparser.Create{
				Element: &spqrparser.KeyRangeDefinition{
					KeyRangeID: "kr1",
					LowerBound: &spqrparser.KeyRangeBound{
						Pivots: [][]byte{{2, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
					},
					ShardID:      "sh1",
					Distribution: &spqrparser.DistributionSelector{ID: "ds"},
					IfNotExists:  true,
				},
			},
		},
		{
			query: "DROP KEY RANGE IF EXISTS kr1",
			exp: &spqrparser.Drop{
				Element:  &spqrparser.KeyRangeSelector{KeyRangeID: "kr1"},
				IfExists: true,
			},
		},
		{
			query: "CREATE REFERENCE TABLE IF NOT EXISTS rr",
			exp: &spqrparser.Create{
				Element: &spqrparser.ReferenceRelationDefinition{
					TableName:   &rfqn.RelationFQN{RelationName: "rr"},
					IfNotExists: true,
				},
			},
		},
		{
			query: "DROP REFERENCE TABLE IF EXISTS rr",
			exp: &spqrparser.Drop{
				Element:  &spqrparser.ReferenceRelationSelector{ID: "rr"},
				IfExists: true,
			},
		},
		{
			query: "ALTER DISTRIBUTION ds ATTACH RELATION IF NOT EXISTS t DISTRIBUTION KEY id",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds"},
					Element: &spqrparser.AttachRelation{
						Relations: []*spqrparser.DistributedRelation{
							{
								Relation:        &rfqn.RelationFQN{RelationName: "t"},
								DistributionKey: []spqrparser.DistributionKeyEntry{{Column: "id"}},
								IfNotExists:     true,
							},
						},
					},
				},
			},
		},
		{
			query: "ALTER DISTRIBUTION ds DETACH RELATION IF EXISTS t",
			exp: &spqrparser.Alter{
				Element: &spqrparser.AlterDistribution{
					Distribution: &spqrparser.DistributionSelector{ID: "ds"},
					Element: &spqrparser.DetachRelation{
						RelationName: &rfqn.RelationFQN{RelationName: "t"},
						IfExists:     true,
					},
				},
			},
		},
	} {
		tmp, err := spqrparser.Parse(tt.query)
		assert.NoError(err, "query %s", tt.query)
		assert.Equal(tt.exp, tmp[0], "query %s", tt.query)
	}
}
