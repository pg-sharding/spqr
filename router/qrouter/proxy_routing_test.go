package qrouter_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/catalog"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/metrics"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/sequences"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/planopts"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/tupleslot"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/planner"
	"github.com/pg-sharding/spqr/router/qrouter"
	"github.com/pg-sharding/spqr/router/rerrors"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/assert"

	"github.com/pg-sharding/lyx/lyx"
)

const MemQDBPath = "memqdb.json"

var metricRegistry = metrics.NewRouterMetricRegistry(prometheus.NewRegistry())

func getIdentityMngr(lc meta.EntityMgr) planner.IdentityRouterCache {
	var seqMngr sequences.SequenceMgr = lc
	identityMgr := planner.NewIdentityRouterCache(uint64(config.RouterConfig().IdentityRangeSize),
		&seqMngr)
	return identityMgr
}

func planHelper(ctx context.Context, qr *qrouter.ProxyQrouter, rm *rmeta.RoutingMetadataContext, stmt lyx.Node, sph session.SessionParamsHolder) (plan.Plan, error) {

	p, err := qr.RouteWithRules(ctx, rm, stmt)

	if err != nil {
		return nil, err
	}

	tmp, err := rm.RouteByTuples(ctx, sph.GetTsa(), qr.DataShardsRoutes())
	if err != nil {
		return nil, err
	}

	p = plan.Combine(p, tmp)

	// set up this variable if not yet
	if p == nil {
		p = &plan.ScatterPlan{
			ExecTargets: qr.DataShardsRoutes(),
		}
	}
	return p, err
}

func TestMultiShardRouting(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "ds1"
	chunk, err := db.CreateDistribution(context.TODO(), &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "create table xx(i int)",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
		},
		{
			query: "DROP TABLE copy_test;",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
			err: nil,
		},
		{
			query: "select current_schema;",
			exp:   &plan.RandomDispatchPlan{},
			err:   nil,
		},
		{
			query: "select current_schema();",
			exp:   &plan.RandomDispatchPlan{},
			err:   nil,
		},
		{
			query: "alter table xx  add column i int;",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
			err: nil,
		},
		{
			query: "vacuum xx;",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
			err: nil,
		},
		{
			query: "analyze xx;",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
			err: nil,
		},
		{
			query: "cluster xx;",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},
			err: nil,
		},
		{
			query: "GRANT SELECT ON TABLE odssd.'eee' TO pp2;			",
			exp: &plan.ScatterPlan{
				IsDDL: true,
			},

			err: nil,
		},
		{
			query: "SELECT * FROM pg_catalog.pg_type",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{Name: "sh2"},
			},
			err: nil,
		},

		{
			query: "SELECT * FROM pg_class",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{Name: "sh2"},
			},
			err: nil,
		},
		{
			query: `SELECT count(*) FROM information_schema.tables WHERE table_schema = CURRENT_SCHEMA() AND table_name = 'people' AND table_type = 'BASE TABLE'`,
			exp:   &plan.RandomDispatchPlan{},
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)
		peGuc, _ := dh.FindStrGUC(session.SPQR_PREFERRED_ENGINE)
		_ = peGuc.Set(dh, "", "")
		dh.SetSeed(67)
		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := pr.PlanQueryExtended(context.TODO(), rm)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestCreateTable(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "ds1"
	chunk, err := db.CreateDistribution(context.TODO(), &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{ForbidDirectShardQueries: true}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "create table xx (i int);",
			exp: &plan.ScatterPlan{
				SubSlice: &plan.ScatterPlan{
					IsDDL:                true,
					CommonOverwriteQuery: "create table xx (i int);",
					OvQueryIsCommon:      true,
					ExecTargets: []kr.ShardKey{
						{Name: "sh1"},
						{Name: "sh2"},
					},
				},
				IsDDL:                true,
				CommonOverwriteQuery: "SELECT spqr_metadata.mark_distributed_relation('xx')",
				OvQueryIsCommon:      true,
				OverwriteCC: &pgproto3.CommandComplete{
					CommandTag: []byte("CREATE TABLE"),
				},
			},

			err: nil,
		},
		{
			query: "create table if not exists xx (i int);",
			exp: &plan.ScatterPlan{
				SubSlice: &plan.ScatterPlan{
					IsDDL:                true,
					CommonOverwriteQuery: "create table if not exists xx (i int);",
					OvQueryIsCommon:      true,
					ExecTargets: []kr.ShardKey{
						{Name: "sh1"},
						{Name: "sh2"},
					},
				},
				IsDDL:                true,
				CommonOverwriteQuery: "INSERT INTO spqr_metadata.spqr_distributed_relations (reloid) VALUES ('xx'::regclass::oid) ON CONFLICT DO NOTHING",
				OvQueryIsCommon:      true,
				OverwriteCC: &pgproto3.CommandComplete{
					CommandTag: []byte("CREATE TABLE"),
				},
			},

			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)
		peGuc, _ := dh.FindStrGUC(session.SPQR_PREFERRED_ENGINE)
		_ = peGuc.Set(dh, "", "")
		dh.SetSeed(67)
		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := pr.PlanQueryExtended(context.TODO(), rm)

		assert.NoError(err, "query %s", tt.query)

		if diff := cmp.Diff(tt.exp, tmp, cmpopts.IgnoreFields(plan.ScatterPlan{}, "RunF"), cmpopts.IgnoreUnexported(plan.ScatterPlan{})); diff != "" {
			assert.Fail(diff, tt.query)
		}
	}
}

func TestScatterQueryRoutingEngineV2(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "ds1"
	ctx := context.TODO()
	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"distrr_mm_test": {
				Name: "distrr_mm_test",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound: kr.KeyRangeBound{
			int64(1),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound: kr.KeyRangeBound{
			int64(11),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "UPDATE distrr_mm_test SET t = 'm' WHERE id IN (3, 34) /* __spqr__engine_v2: true */;",
			exp: &plan.ScatterPlan{
				SubPlan: &plan.ScatterPlan{
					SubPlan: &plan.ModifyTable{},
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query: "DELETE FROM distrr_mm_test WHERE id IN (3, 34) /* __spqr__engine_v2: true */;",
			exp: &plan.ScatterPlan{
				SubPlan: &plan.ScatterPlan{
					SubPlan: &plan.ModifyTable{},
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query: "INSERT INTO distrr_mm_test (id) VALUES (3), (34) /* __spqr__engine_v2: false */;",
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO distrr_mm_test (id) VALUES (3) /* __spqr__engine_v2: false */;`,
					"sh2": `INSERT INTO distrr_mm_test (id) VALUES (34) /* __spqr__engine_v2: false */;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query: `INSERT INTO distrr_mm_test (id, a, b, c) VALUES (3, now(), 'abb', '{"a" : "b()"}'), (34, now(), 'bcc', '{"c" : "d()"}') /* __spqr__engine_v2: false */;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO distrr_mm_test (id, a, b, c) VALUES (3, now(), 'abb', '{"a" : "b()"}') /* __spqr__engine_v2: false */;`,
					"sh2": `INSERT INTO distrr_mm_test (id, a, b, c) VALUES (34, now(), 'bcc', '{"c" : "d()"}') /* __spqr__engine_v2: false */;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query: "INSERT INTO distrr_mm_test (id) VALUES (3), (34) /* __spqr__engine_v2: true */;",
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO distrr_mm_test (id) VALUES (3) /* __spqr__engine_v2: true */;`,
					"sh2": `INSERT INTO distrr_mm_test (id) VALUES (34) /* __spqr__engine_v2: true */;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)
		dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)

		rm, err := pr.AnalyzeQuery(context.TODO(), dh, &config.FrontendRule{}, tt.query, parserRes[0], &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(err, tt.query)

		tmp, err := pr.PlanQuery(context.TODO(), rm)

		if tt.err != nil {
			assert.Equal(tt.err, err, tt.query)
		} else {
			assert.NotNil(tmp, tt.query)
			tmp.SetStmt(nil) /* dont check stmt */

			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp, tt.query)
		}
	}
}

func TestRoutingByExpression(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "ds1"
	ctx := context.TODO()
	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeUinteger},
		Relations: map[string]*qdb.DistributedRelation{
			"distrr_mm_test": {
				Name: "distrr_mm_test",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						HashFunction: "murmur",
						Expr: qdb.RoutingExpr{
							ColRefs: []qdb.TypedColRef{
								{
									ColName: "id1",
									ColType: qdb.ColumnTypeInteger,
								},

								{
									ColName: "id2",
									ColType: qdb.ColumnTypeVarcharHashed,
								},
							},
						},
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound: kr.KeyRangeBound{
			uint64(0),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeUinteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound: kr.KeyRangeBound{
			uint64(2147483648),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeUinteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: `
			WITH vals(x,y) AS (VALUES(5, 'jidw'), (100, 'jidw'))
			SELECT * FROM distrr_mm_test d JOIN vals v ON d.id1 = v.x AND d.id2 = v.y;`,
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh2",
					},
					{
						Name: "sh1",
					},
				},
			},
			err: nil,
		},
		{
			query: "UPDATE distrr_mm_test SET t = 'm' WHERE id1 IN (5, 100) AND id2 IN ('jidw', 'jidw');",
			exp: &plan.ScatterPlan{
				SubPlan: &plan.ScatterPlan{
					SubPlan: &plan.ModifyTable{},
				},
				ExecTargets: []kr.ShardKey{{Name: "sh2"}, {Name: "sh1"}},
			},
		},
		{
			query: "DELETE FROM distrr_mm_test WHERE id1 IN (5, 100) AND id2 IN ('jidw', 'jidw');",
			exp: &plan.ScatterPlan{
				SubPlan: &plan.ScatterPlan{
					SubPlan: &plan.ModifyTable{},
				},
				ExecTargets: []kr.ShardKey{{Name: "sh2"}, {Name: "sh1"}},
			},
		},

		{
			query: "INSERT INTO distrr_mm_test (id1, id2) VALUES(100, 'jidw');",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: "read-write",
			},
			err: nil,
		},
		{
			query: "SELECT * FROM distrr_mm_test WHERE id1 = 100 AND id2 = 'jidw';",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: "read-write",
			},
			err: nil,
		},

		{
			query: "SELECT * FROM distrr_mm_test WHERE id1 = 2 AND id2 = 'jidw';",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: "read-write",
			},
			err: nil,
		},
		{
			query: "SELECT * FROM distrr_mm_test WHERE id1 = 5 AND id2 = 'jidw';",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: "read-write",
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)
		dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)

		rm, err := pr.AnalyzeQuery(context.TODO(), dh, &config.FrontendRule{}, tt.query, parserRes[0], &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(err, tt.query)

		tmp, err := pr.PlanQuery(context.TODO(), rm)

		if tt.err != nil {
			assert.Equal(tt.err, err, tt.query)
		} else {
			tmp.SetStmt(nil) /* dont check stmt */

			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp, tt.query)
		}
	}
}

func TestReferenceRelationSequenceRouting(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	chunk, err := db.CreateDistribution(context.TODO(), &qdb.Distribution{
		ID:       distributions.REPLICATED,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"test_ref_rel": {
				Name: "test_ref_rel",
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)

	chunk, err = db.CreateSequence(context.TODO(), "s1", 10)
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)

	_ = db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
		ColumnSequenceMapping: map[string]string{
			"id1": "s1",
		},
		ShardIDs: []string{
			"sh1", "sh2",
		},
	})

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		// we do not currently support SELECT rewrite
		{
			query: `INSERT INTO test_ref_rel SELECT 1;`,
			err:   rerrors.NewComplexQueryError(),
		},
		{
			query: `INSERT INTO test_ref_rel (i) VALUES (1), (2);`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						ResultRelationIsRef: true,
						AutoLinearize:       true,
					},
				},
				CommonOverwriteQuery: `INSERT INTO test_ref_rel (id1, i) VALUES (11, 1), (12, 2);`,
				OvQueryIsCommon:      true,
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, "dd")
		dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)

		rm, err := pr.AnalyzeQuery(context.TODO(), dh, &config.FrontendRule{}, tt.query, parserRes[0], &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(err, tt.query)

		tmp, err := pr.PlanQuery(context.TODO(), rm)

		if tt.err != nil {
			assert.Equal(tt.err, err, tt.query)
		} else {
			assert.NoError(err, "query %s", tt.query)

			assert.NotNil(tmp, tt.query)
			tmp.SetStmt(nil) /* dont check stmt */

			assert.Equal(tt.exp, tmp, tt.query)
		}
	}
}

func TestReferenceRelationRouting(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	chunk, err := db.CreateDistribution(context.TODO(), &qdb.Distribution{
		ID:       distributions.REPLICATED,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"test_ref_rel": {
				Name: "test_ref_rel",
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)

	_ = db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
		ShardIDs:  []string{"sh1", "sh2"},
	})

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: `INSERT INTO test_ref_rel VALUES(1) returning *;`,
			exp: &plan.DataRowCustomProcess{
				Plan: &plan.ScatterPlan{
					BasePlan: plan.BasePlan{
						H: planopts.PlanOpts{
							ResultRelationIsRef: true,
							AutoLinearize:       true,
						},
					},
					CommonOverwriteQuery: "INSERT INTO test_ref_rel VALUES(1) returning *;",
					OvQueryIsCommon:      true,
					ExecTargets: []kr.ShardKey{
						{
							Name: "sh1",
						},
						{
							Name: "sh2",
						},
					},
				},
				CustomRowProcess: plan.RowFilter(kr.ShardKey{
					Name: "sh1",
				}),
			},
		},
		{
			query: `INSERT INTO test_ref_rel VALUES(1) ;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						ResultRelationIsRef: true,
						AutoLinearize:       true,
					},
				},
				CommonOverwriteQuery: "INSERT INTO test_ref_rel VALUES(1) ;",
				OvQueryIsCommon:      true,
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
		},

		{
			query: `WITH data as (VALUES(1)) INSERT INTO test_ref_rel SELECT * FROM data;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan: &plan.ScatterPlan{
					BasePlan: plan.BasePlan{
						H: planopts.PlanOpts{
							ResultRelationIsRef: true,
						},
					},
					SubPlan: &plan.ModifyTable{
						ExecTargets: []kr.ShardKey{
							{
								Name: "sh1",
							},
							{
								Name: "sh2",
							},
						},
					},

					ExecTargets: []kr.ShardKey{
						{
							Name: "sh1",
						},
						{
							Name: "sh2",
						},
					},
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
		},
		{
			/* XXX: with (proper) engine v2, this should we 2-slice split-update plan */
			query: `UPDATE test_ref_rel SET i = i + 1 ;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						ResultRelationIsRef: true,
						AutoLinearize:       true,
					},
				},
				SubPlan: &plan.ModifyTable{
					ExecTargets: []kr.ShardKey{
						{
							Name: "sh1",
						},
						{
							Name: "sh2",
						},
					},
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
		},
		{
			query: `DELETE FROM test_ref_rel WHERE i = 2;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						ResultRelationIsRef: true,
						AutoLinearize:       true,
					},
				},
				SubPlan: &plan.ModifyTable{
					ExecTargets: []kr.ShardKey{
						{
							Name: "sh1",
						},
						{
							Name: "sh2",
						},
					},
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, "dd")
		dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)

		rm, err := pr.AnalyzeQuery(context.TODO(), dh, &config.FrontendRule{}, tt.query, parserRes[0], &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(err, tt.query)

		tmp, err := pr.PlanQuery(context.TODO(), rm)

		if tt.err != nil {
			assert.Equal(err, tt.err, tt.query)
		} else {
			assert.NotNil(tmp, tt.query)
			tmp.SetStmt(nil) /* dont check stmt */

			assert.NoError(err, "query %s", tt.query)

			if custom, ok := tmp.(*plan.DataRowCustomProcess); ok {
				if assert.NotNil(custom.CustomRowProcess) {
					row := &pgproto3.DataRow{Values: [][]byte{[]byte("1")}}
					assert.Same(row, custom.CustomRowProcess(row, kr.ShardKey{Name: "sh1"}, custom.OpaqueInfo))
					assert.Nil(custom.CustomRowProcess(row, kr.ShardKey{Name: "sh2"}, custom.OpaqueInfo))
				}
				// Functions cannot be compared with assert.Equal.
				custom.CustomRowProcess = nil
				tt.exp.(*plan.DataRowCustomProcess).CustomRowProcess = nil
			}
			assert.Equal(tt.exp, tmp, tt.query)
		}
	}

	for _, preferredEngine := range []string{"", planner.EnhancedEngineVersion} {
		for _, query := range []string{
			"INSERT INTO test_ref_rel VALUES (1) ON CONFLICT DO NOTHING",
			"INSERT INTO test_ref_rel SELECT 1",
			"UPDATE test_ref_rel SET i = i + 1",
			"UPDATE test_ref_rel SET i = i + 1 WHERE i = 1 RETURNING *",
			"DELETE FROM test_ref_rel",
			"DELETE FROM test_ref_rel WHERE i = 1 RETURNING *",
			"SELECT * FROM test_ref_rel",
		} {
			stmts, _, err := lyx.Parse(query)
			if !assert.NoError(err) {
				return
			}
			dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
			dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)
			guc, err := dh.FindStrGUC(session.SPQR_PREFERRED_ENGINE)
			if !assert.NoError(err) || !assert.NoError(guc.Set(dh, preferredEngine, "")) {
				return
			}
			rm, err := pr.AnalyzeQuery(context.Background(), dh, &config.FrontendRule{}, query, stmts[0], &rmeta.MetadataCache{
				Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
			})
			if !assert.NoError(err) {
				return
			}
			p, err := pr.PlanQuery(context.Background(), rm)
			if !assert.NoError(err) || !assert.NotNil(p) {
				return
			}
			_, readOnly := stmts[0].(*lyx.Select)
			assert.Equal(!readOnly, p.Opts().AutoLinearize, "engine %q: %s", preferredEngine, query)
		}
	}

	query := "SELECT pg_advisory_xact_lock(1) LIMIT 1"
	stmts, _, err := lyx.Parse(query)
	if !assert.NoError(err) {
		return
	}
	dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
	dh.SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)
	advisoryGuc, err := dh.FindStrGUC(session.SPQR_ADVISORY_LOCK_BEHAVIOUR)
	if !assert.NoError(err) || !assert.NoError(advisoryGuc.Set(dh, session.VirtualParamLevelTxBlock, string(config.AdvisoryLockBehaviourScatter))) {
		return
	}
	postprocessingGuc, err := dh.FindBoolGUC(session.SPQR_ALLOW_POSTPROCESSING)
	if !assert.NoError(err) || !assert.NoError(postprocessingGuc.Set(dh, session.VirtualParamLevelTxBlock, true)) {
		return
	}
	rm, err := pr.AnalyzeQuery(context.Background(), dh, &config.FrontendRule{}, query, stmts[0], &rmeta.MetadataCache{
		Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
	})
	if !assert.NoError(err) {
		return
	}
	p, err := pr.PlanQuery(context.Background(), rm)
	if !assert.NoError(err) || !assert.NotNil(p) {
		return
	}
	assert.IsType(&plan.VirtualPlan{}, p)
	assert.True(p.Opts().AutoLinearize)
}

func TestComment(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()
	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID: distribution,
		ColTypes: []string{
			qdb.ColumnTypeInteger,
		},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound: kr.KeyRangeBound{
			int64(1),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound: kr.KeyRangeBound{
			int64(11),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "select /* oiwejow--23**/ * from  xx where i = 4;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp)
	}
}

func TestCTE(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query          string
		distributionID string
		exp            plan.Plan
		err            error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID: distribution,

		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"t": {
				Name: "t",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1", LowerBound: kr.KeyRangeBound{
			int64(1),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2", LowerBound: kr.KeyRangeBound{
			int64(11),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh3",
		Distribution: distribution,
		ID:           "id3", LowerBound: kr.KeyRangeBound{
			int64(21),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	expressionDistribution := "dd_expr"
	chunk, err = db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       expressionDistribution,
		ColTypes: []string{qdb.ColumnTypeUinteger},
		Relations: map[string]*qdb.DistributedRelation{
			"t_expr": {
				Name: "t_expr",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						HashFunction: "murmur",
						Expr: qdb.RoutingExpr{
							ColRefs: []qdb.TypedColRef{
								{ColName: "id1", ColType: qdb.ColumnTypeInteger},
								{ColName: "id2", ColType: qdb.ColumnTypeVarcharHashed},
							},
						},
					},
				},
			},
		},
	})
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, chunk))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: expressionDistribution,
		ID:           "expr_id1",
		LowerBound:   kr.KeyRangeBound{uint64(0)},
		ColumnTypes:  []string{qdb.ColumnTypeUinteger},
	}).ToDB())
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: expressionDistribution,
		ID:           "expr_id2",
		LowerBound:   kr.KeyRangeBound{uint64(2147483648)},
		ColumnTypes:  []string{qdb.ColumnTypeUinteger},
	}).ToDB())
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
		"sh3": {ID: "sh3"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: `
		WITH vals (x) AS (
			INSERT INTO t (i) VALUES (1), (202) returning *
		)
		SELECT 
			*
		FROM vals;
		`,
			err: nil,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						AutoLinearize: true,
					},
				},
				SubPlan: &plan.ModifyTable{},
				OverwriteQuery: map[string]string{"sh1": `
		WITH vals (x) AS (
			INSERT INTO t (i) VALUES (1) returning *
		)
		SELECT 
			*
		FROM vals;
		`, "sh3": `
		WITH vals (x) AS (
			INSERT INTO t (i) VALUES (202) returning *
		)
		SELECT 
			*
		FROM vals;
		`},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh3",
					},
				},
			},
		},

		{
			query: `
		WITH vals (x) AS (
			INSERT INTO t (i,a,b) VALUES (1,6,7), (202,6,7) returning *
		)
		SELECT 
			*
		FROM vals;
		`,
			err: nil,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{
					H: planopts.PlanOpts{
						AutoLinearize: true,
					},
				},
				SubPlan: &plan.ModifyTable{},
				OverwriteQuery: map[string]string{"sh1": `
		WITH vals (x) AS (
			INSERT INTO t (i,a,b) VALUES (1,6,7) returning *
		)
		SELECT 
			*
		FROM vals;
		`, "sh3": `
		WITH vals (x) AS (
			INSERT INTO t (i,a,b) VALUES (202,6,7) returning *
		)
		SELECT 
			*
		FROM vals;
		`},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh3",
					},
				},
			},
		},

		{
			query: `
		WITH vals (x) AS (
			VALUES (1), (202)
		)
		SELECT 
			*
		FROM t r
		JOIN vals 
			ON r.i = vals.x;
		`,
			err: nil,
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh3",
					},
				},
			},
		},

		{
			query: `
			WITH vals (y, z, x) AS (
				VALUES (
					2,
					4,
					1
				)
			)
			SELECT 
				*
			FROM t r
			JOIN vals 
				ON r.i = vals.x;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `
			WITH vals (x, y, z) AS (
				VALUES (
					1,
					2,
					4
				)
			)
			SELECT 
				*
			FROM t r
			JOIN vals 
				ON r.i = vals.x;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `
			WITH vv (x, y, z) AS (VALUES (1, 2, 3)) SELECT * FROM t t, vv v  WHERE t.i = v.x;`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},
		{
			query: `
			WITH vv (x, y, z) AS (VALUES (1, 2, 3)) SELECT * FROM t t, vv  WHERE t.i = vv.x;`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `
			WITH vv AS 
				(SELECT i + 1 FROM t WHERE i = 11)
			INSERT INTO t (i) TABLE vv;
			`,

			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `WITH qqq AS (
				
			  DELETE FROM t
			  WHERE i = 10 and (k, j) IN (
			  (12::int, 14))
			  )

			  SELECT * FROM qqq;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (1), (202)) INSERT INTO t(i) SELECT x FROM vals;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (1)) INSERT INTO t(i) SELECT x FROM vals;`,
					"sh3": `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (202)) INSERT INTO t(i) SELECT x FROM vals;`,
				},
				ExecTargets: []kr.ShardKey{{Name: "sh1"}, {Name: "sh3"}},
			},
		},
		{
			query: `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (1), (202)), selected AS (SELECT v.x FROM vals v JOIN t ON t.i = v.x) INSERT INTO t(i) SELECT x FROM selected;`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				OverwriteQuery: map[string]string{
					"sh1": `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (1)), selected AS (SELECT v.x FROM vals v JOIN t ON t.i = v.x) INSERT INTO t(i) SELECT x FROM selected;`,
					"sh3": `WITH ignored(x) AS (VALUES (7)), vals(x) AS (VALUES (202)), selected AS (SELECT v.x FROM vals v JOIN t ON t.i = v.x) INSERT INTO t(i) SELECT x FROM selected;`,
				},
				ExecTargets: []kr.ShardKey{{Name: "sh1"}, {Name: "sh3"}},
			},
		},
		{
			query:          `WITH vals (x) AS (INSERT INTO t_expr (id1, id2, val) VALUES (5, 'jidw', 6), (100, 'jidw', 6) RETURNING *) SELECT * FROM vals;`,
			distributionID: expressionDistribution,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `WITH vals (x) AS (INSERT INTO t_expr (id1, id2, val) VALUES (100, 'jidw', 6) RETURNING *) SELECT * FROM vals;`,
					"sh2": `WITH vals (x) AS (INSERT INTO t_expr (id1, id2, val) VALUES (5, 'jidw', 6) RETURNING *) SELECT * FROM vals;`,
				},
				ExecTargets: []kr.ShardKey{{Name: "sh1"}, {Name: "sh2"}},
			},
		},
		{
			query: `
			WITH xxxx AS (
				SELECT * from t where i = 1
			)
			SELECT * from xxxx;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},
		{
			query: `
			WITH xxxx AS (
				SELECT * from t where i = 1
			),
			zzzz AS (
				UPDATE t 
				SET a = 0
				WHERE i = 1 AND (SELECT COUNT(*) FROM xxxx WHERE b = 0) = 1
			)	
			SELECT * FROM xxxx;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},
		// {
		// 	query: `
		// 	WITH xxxx AS (
		// 		SELECT * from t where i = 1
		// 	),
		// 	zzzz AS (
		// 		UPDATE t
		// 		SET a = 0
		// 		WHERE i = 12
		// 	)
		// 	SELECT * FROM xxxx;
		// 	`,
		// 	err: nil,
		// 	exp: plan.SkipRoutingState{},
		// },
		{
			query: `
			WITH xxxx AS (
				SELECT * from t where i = 1
			),
			zzzz AS (
				UPDATE t
				SET a = 0
				WHERE i = 2
			)
			SELECT * FROM xxxx;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		testDistribution := tt.distributionID
		if testDistribution == "" {
			testDistribution = distribution
		}
		dh.SetDistribution(session.VirtualParamLevelTxBlock, testDistribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
		} else {
			assert.Error(err, "query %s", tt.query)
		}

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestSingleShard(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"

	chunk, err := db.CreateDistribution(context.TODO(), &qdb.Distribution{
		ID: distribution,
		ColTypes: []string{
			qdb.ColumnTypeInteger,
		},
		Relations: map[string]*qdb.DistributedRelation{
			"t": {
				Name: "t",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"tt": {
				Name: "tt",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
			"tt2": {
				Name: "tt2",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
			"yy": {
				Name: "yy",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"xxtt1": {
				Name: "xxtt1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"xxtt1_sch": {
				Name:       "xxtt1_sch",
				SchemaName: "sh1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"xxmixed": {
				Name: "xxmixed",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})

	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), chunk)
	assert.NoError(err)
	ctx := context.TODO()

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound: kr.KeyRangeBound{
			int64(1),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound: kr.KeyRangeBound{
			int64(11),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeInteger,
		},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{

		{
			query: "select (select sum(j) from xxtt1 where i = 112);",

			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "select (select sum(j) from sh1.xxtt1_sch where i = 112);",

			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM xxtt1 a WHERE i IN (1,11,111)",
			exp: &plan.ScatterPlan{
				OverwriteQuery: map[string]string{},
				ExecTargets: []kr.ShardKey{
					{Name: "sh1"},
					{Name: "sh2"},
				},
			},
			err: nil,
		},
		/* TODO: fix */
		// {
		// 	query: `INSERT INTO t (i, b, c) SELECT 1,2,3 UNION ALL SELECT 2, 3, 4;`,
		// 	exp:   plan.ShardDispatchPlan{},
		// 	err:   nil,
		// },
		{
			query: ` select * from tt where id in (select * from tt2 g where g.id = 7);`,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
		{
			query: "SELECT * FROM sh1.xxtt1_sch WHERE sh1.xxtt1_sch.i = 21;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM xxtt1 a WHERE a.i = 21 and w_idj + w_idi != 0;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM xxtt1 a WHERE a.i = '21' and w_idj + w_idi != 0;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: `
			DELETE
				FROM t
			WHERE
				j =
				any(array(select * from t where i <= 2))
			/* __spqr__default_route_behaviour: BLOCK */  returning *;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},

		{
			query: `
			DELETE
				FROM t
			WHERE
				i =
				any(array(select * from t where i <= 2))
			/* __spqr__default_route_behaviour: BLOCK */  returning *;
			`,
			err: nil,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
		},
		{
			query: "select * from  xx where i = 4;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "INSERT INTO xx (i) SELECT 20;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "select * from  xx where i = 11;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "Insert into xx (i) values (1), (2)",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		/* TODO: same query but without alias should work:
		* Insert into xx (i) select * from yy where i = 8
		 */
		{
			query: "Insert into xx (i) select * from yy a where a.i = 8",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM xxmixed WHERE i BETWEEN 22 AND 30 ORDER BY id;;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM t WHERE i = 12 AND j = 1;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		/* TODO: fix aliasing here  */
		{
			query: "SELECT * FROM t t WHERE t.i = 12 UNION ALL SELECT * FROM xxmixed x WHERE x.i = 22;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestInsertOffsets(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"people": {
				Name: "people",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
			"xxtt1": {
				Name: "xxtt1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "w_id",
					},
				},
			},
		},
	})

	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		LowerBound: []any{int64(1)},

		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		LowerBound: []any{int64(11)},

		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: `/* VALUES (99) */ INSERT INTO xx(i) VALUES (1), (20);`,
			exp: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `/* VALUES (99) */ INSERT INTO xx(i) VALUES (1);`,
					"sh2": `/* VALUES (99) */ INSERT INTO xx(i) VALUES (20);`,
				},
				ExecTargets: []kr.ShardKey{{Name: "sh1"}, {Name: "sh2"}},
			},
		},

		{
			query: `INSERT INTO xxtt1 SELECT * FROM xxtt1 a WHERE a.w_id = 20;`,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: `
			INSERT INTO xxtt1 (j, i, w_id) VALUES(2121221, -211212, 21);
			`,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
		{
			query: `
			INSERT INTO "people" ("first_name","last_name","email","id") VALUES ('John','Smith','',1) RETURNING "id"`,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
		{
			query: `
			INSERT INTO xxtt1 (j, w_id) SELECT a, 20 from unnest(ARRAY[10]) a
			`,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "Insert into xx (i, j, k) values (1, 12, 13), (2, 3, 4)",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestJoins(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"sshjt1": {
				Name: "sshjt1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"xjoin": {
				Name: "xjoin",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
			"yjoin": {
				Name: "yjoin",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})

	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound:   []any{int64(11)},
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound:   []any{int64(11)},
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "SELECT * FROM sshjt1 a join sshjt1 b ON TRUE WHERE a.i = 12 AND b.j = a.j;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM sshjt1 join sshjt1 ON TRUE WHERE sshjt1.i = 12 AND sshjt1.j = sshjt1.j;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "SELECT * FROM xjoin x JOIN yjoin y on x.i=y.i where x.i = 15 ORDER BY id;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		/* column reference ambiguity */
		{
			query: "SELECT * FROM xjoin x JOIN yjoin y on x.i=y.i where i = 15 ORDER BY id;",
			exp:   nil,

			err: rerrors.NewComplexQueryError().Hint("relation reference ambiguity by alias/colref: /i"),
		},

		// non-sharding columns
		{
			query: "SELECT * FROM xjoin a JOIN yjoin b ON a.j = b.j;",
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		if tt.err != nil {

			if err := planner.AnalyzeQueryV1(context.TODO(), rm, stmt); err != nil {

				assert.Equal(tt.err, err, "query %s", tt.query)
			} else {
				_, err := planHelper(context.TODO(), pr, rm, stmt, dh)

				assert.Equal(tt.err, err, "query %s", tt.query)
			}
		} else {

			assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt), tt.query)

			tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp, tt.query)
		}
	}
}

func TestUnnest(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xxtt1": {
				Name: "xxtt1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound:   []any{int64(11)},
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound:   []any{int64(11)},
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{

		{
			query: "INSERT INTO xxtt1 (j, i) SELECT a, 20 from unnest(ARRAY[10]) a;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: "UPDATE xxtt1 set j=a.j from unnest(ARRAY[(1,10)]) as a(i int, j int) where i=20 and xxtt1.j=a.j;",
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh2",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestCopySingleShard(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound:   []any{int64(1)},

		ColumnTypes: []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound:   []any{int64(11)},

		ColumnTypes: []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "COPY xx FROM STDIN WHERE i = 1;",
			exp:   &plan.CopyPlan{},
			err:   nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		guc, _ := dh.FindStrGUC(session.SPQR_DEFAULT_ROUTE_BEHAVIOUR)
		_ = guc.Set(dh, session.VirtualParamLevelTxBlock, "BLOCK")

		stmt := parserRes[0]
		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := pr.PlanQueryExtended(context.TODO(), rm)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp)
	}
}

func TestCopyMultiShard(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query string
		exp   plan.Plan
		err   error
	}
	/* TODO: fix by adding configurable setting */
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"xx": {
				Name: "xx",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "i",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "id1",
		LowerBound:   []any{int64(1)},

		ColumnTypes: []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh2",
		Distribution: distribution,
		ID:           "id2",
		LowerBound:   []any{int64(11)},

		ColumnTypes: []string{qdb.ColumnTypeInteger},
	}).ToDB())

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query: "COPY xx FROM STDIN",
			exp:   &plan.CopyPlan{},
			err:   nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, distribution)

		guc, _ := dh.FindStrGUC(session.SPQR_DEFAULT_ROUTE_BEHAVIOUR)
		_ = guc.Set(dh, session.VirtualParamLevelTxBlock, "BLOCK")
		scatterGuc, _ := dh.FindBoolGUC(session.SPQR_SCATTER_QUERY)
		_ = scatterGuc.Set(dh, session.VirtualParamLevelStatement, false)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := pr.PlanQueryExtended(context.TODO(), rm)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestSetStmt(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query        string
		distribution string
		exp          plan.Plan
		err          error
	}
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution1 := "ds1"
	distribution2 := "ds2"
	ctx := context.TODO()

	chunk1, err := db.CreateDistribution(ctx, qdb.NewDistribution(distribution1, nil))
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk1)
	assert.NoError(err)

	chunk2, err := db.CreateDistribution(ctx, qdb.NewDistribution(distribution2, nil))
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk2)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, &qdb.KeyRange{
		ShardID:        "sh1",
		DistributionId: distribution1,
		KeyRangeID:     "id1",
		LowerBound:     [][]byte{[]byte("1")},
	})

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, &qdb.KeyRange{
		ShardID:        "sh2",
		DistributionId: distribution2,
		KeyRangeID:     "id2",
		LowerBound:     [][]byte{[]byte("1")},
	})

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query:        "SET extra_float_digits = 3",
			distribution: distribution1,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SET application_name = 'jiofewjijiojioji';",
			distribution: distribution2,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SHOW TRANSACTION ISOLATION LEVEL;",
			distribution: distribution1,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, tt.distribution)

		stmt := parserRes[0]
		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := pr.PlanQueryExtended(context.TODO(), rm)

		assert.NoError(err, "query %s", tt.query)

		assert.Equal(tt.exp, tmp, tt.query)
	}
}

func TestRouteWithRules_Select(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query        string
		distribution string
		exp          plan.Plan
		err          error
	}
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := &qdb.Distribution{
		ID:       "ds1",
		ColTypes: []string{qdb.ColumnTypeVarchar},
		Relations: map[string]*qdb.DistributedRelation{
			"users": {
				Name: "users",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
		},
	}
	unusedDistribution := &qdb.Distribution{
		ID:       "ds2",
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"documents": {
				Name: "documents",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
		},
	}
	ctx := context.TODO()

	chunk1, err := db.CreateDistribution(ctx, distribution)
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk1)
	assert.NoError(err)

	chunk2, err := db.CreateDistribution(ctx, unusedDistribution)
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk2)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, &qdb.KeyRange{
		ShardID:        "sh1",
		DistributionId: distribution.ID,
		KeyRangeID:     "id1",
		LowerBound:     [][]byte{[]byte("00000000-0000-0000-0000-000000000000")},
	})

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	statements, err = db.CreateKeyRange(ctx, &qdb.KeyRange{
		ShardID:        "sh2",
		DistributionId: unusedDistribution.ID,
		KeyRangeID:     "id2",
		LowerBound:     [][]byte{[]byte("1")},
	})

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query:        "SELECT * FROM information_schema.columns;",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},

		{
			query:        "SELECT * FROM information_schema.sequences;",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "select * from documents where id in (select 2);",
			distribution: distribution.ID,
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT * FROM pg_class a JOIN users b ON true WHERE b.id = '00000000-0000-1111-0000-000000000000';",
			distribution: distribution.ID,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query:        "SELECT NOT pg_is_in_recovery();",
			distribution: distribution.ID,
			exp: &plan.VirtualPlan{
				TTS: &tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("pg_is_in_recovery"),
							DataTypeOID:  catalog.BOOLOID,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
					},
					Raw: [][][]byte{{{byte('t')}}},
				}},
			err: nil,
		},

		{
			query:        "SELECT * FROM information_schema.columns JOIN tt ON true",
			distribution: distribution.ID,
			exp:          nil,
			err:          rerrors.ErrInformationSchemaCombinedQuery,
		},
		{
			query:        "SELECT * FROM information_schema.columns JOIN pg_class ON true;",
			distribution: distribution.ID,
			exp:          nil,
			err:          rerrors.ErrInformationSchemaCombinedQuery,
		},
		{
			query:        "SELECT * FROM pg_class JOIN users ON true;",
			distribution: distribution.ID,
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT * FROM pg_tables WHERE schemaname = 'information_schema'",
			distribution: distribution.ID,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{Name: "sh2"},
			},
			err: nil,
		},
		{
			query:        "SELECT current_schema;",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SELECT current_schema();",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SELECT pg_is_in_recovery();",
			distribution: distribution.ID,
			exp: &plan.VirtualPlan{
				TTS: &tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("pg_is_in_recovery"),
							DataTypeOID:  catalog.BOOLOID,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
					},
					Raw: [][][]byte{{{byte('f')}}},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT __spqr__is_ready();",
			distribution: distribution.ID,
			exp: &plan.VirtualPlan{
				TTS: &tupleslot.TupleTableSlot{

					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("__spqr__is_ready"),
							DataTypeOID:  catalog.BOOLOID,
							TypeModifier: -1,
							DataTypeSize: 1,
						},
					},
					Raw: [][][]byte{{{byte('f')}}},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT set_config('log_statement_stats', 'off', false);",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SELECT version()",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SELECT 1;",
			distribution: distribution.ID,
			exp: &plan.VirtualPlan{
				TTS: &tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("?column?"),
							DataTypeOID:  catalog.INT4OID,
							TypeModifier: -1,
							DataTypeSize: 4,
						},
					},
					Raw: [][][]byte{{[]byte("1")}},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT true;",
			distribution: distribution.ID,
			exp:          &plan.RandomDispatchPlan{},
			err:          nil,
		},
		{
			query:        "SELECT 'Hello, world!'",
			distribution: distribution.ID,
			exp: &plan.VirtualPlan{
				TTS: &tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						pgproto3.FieldDescription{
							Name:         []byte("?column?"),
							DataTypeOID:  catalog.TEXTOID,
							TypeModifier: -1,
							DataTypeSize: -1,
						},
					},
					Raw: [][][]byte{{[]byte("Hello, world!")}},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT * FROM users;",
			distribution: distribution.ID,
			exp: &plan.ScatterPlan{
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			err: nil,
		},
		{
			query:        "SELECT * FROM users WHERE id = '5f57cd31-806f-4789-a6fa-1d959ec4c64a';",
			distribution: distribution.ID,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},

		{
			query: `
			SELECT c.relname, NULL::pg_catalog.text FROM pg_catalog.pg_class c WHERE c.relkind IN ('r', 'p') AND (c.relname) LIKE 'x%' AND pg_catalog.pg_table_is_visible(c.oid) AND c.relnamespace <> (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'pg_catalog')
UNION ALL
SELECT NULL::pg_catalog.text, n.nspname FROM pg_catalog.pg_namespace n WHERE n.nspname LIKE 'x%' AND n.nspname NOT LIKE E'pg\\_%'
LIMIT 1000
`,
			distribution: distribution.ID,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{Name: "sh2"},
			},
			err: nil,
		},

		{
			query:        "SELECT * FROM users WHERE '5f57cd31-806f-4789-a6fa-1d959ec4c64a' = id;",
			distribution: distribution.ID,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, tt.distribution)
		dh.SetSeed(67)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		_ = planner.AnalyzeQueryV1(context.TODO(), rm, stmt)
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)
			assert.Equal(tt.exp, tmp, tt.query)
		} else {
			assert.Error(tt.err, err, tt.query)
		}
	}
}

func TestHashRouting(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query        string
		distribution string
		exp          plan.Plan
		err          error
	}
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution1 := "ds1"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx,
		qdb.NewDistribution(distribution1,
			[]string{qdb.ColumnTypeVarcharHashed}))
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution1,
		ID:           "id1",
		LowerBound: kr.KeyRangeBound{
			uint64(1),
		},
		ColumnTypes: []string{
			qdb.ColumnTypeVarcharHashed,
		},
	}).ToDB(),
	)

	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, statements))

	err = db.AlterDistributionAttach(context.TODO(), distribution1, []*qdb.DistributedRelation{
		{
			Name: "xx",
			DistributionKey: []qdb.DistributionKeyEntry{
				{
					Column:       "col1",
					HashFunction: "murmur",
				},
			},
		},
	})

	assert.NoError(err)

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	pr, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{
		DefaultRouteBehaviour: "BLOCK",
	}, nil, getIdentityMngr(lc), metricRegistry)

	assert.NoError(err)

	for _, tt := range []tcase{
		{
			query:        "INSERT INTO xx (col1) VALUES ('Hello, world!');",
			distribution: distribution1,
			exp: &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: "sh1",
				},
				TargetSessionAttrs: config.TargetSessionAttrsRW,
			},
			err: nil,
		},
	} {
		parserRes, _, err := lyx.Parse(tt.query)

		assert.NoError(err, "query %s", tt.query)

		dh := session.NewSimpleHandler(config.TargetSessionAttrsRW, false, "")
		dh.SetDistribution(session.VirtualParamLevelTxBlock, tt.distribution)

		stmt := parserRes[0]

		rm := rmeta.NewRoutingMetadataContext(dh, &config.FrontendRule{}, tt.query, stmt, pr.CSM(), pr.Mgr(), &rmeta.MetadataCache{
			Distributions: map[rfqn.RelationFQN]*distributions.Distribution{},
		})

		assert.NoError(planner.AnalyzeQueryV1(context.TODO(), rm, stmt))
		tmp, err := planHelper(context.TODO(), pr, rm, stmt, dh)

		if tt.err == nil {
			assert.NoError(err, "query %s", tt.query)

			assert.Equal(tt.exp, tmp, tt.query)
		} else {
			assert.Error(tt.err, err, tt.query)
		}
	}
}
func prepareTestCheckTableIsRoutable(t *testing.T) (*qrouter.ProxyQrouter, error) {
	assert := assert.New(t)
	db, _ := qdb.NewMemQDB(MemQDBPath)
	distribution := "dd"
	ctx := context.TODO()

	chunk, err := db.CreateDistribution(ctx, &qdb.Distribution{
		ID:       distribution,
		ColTypes: []string{qdb.ColumnTypeInteger},
		Relations: map[string]*qdb.DistributedRelation{
			"table1": {
				Name: "table1",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
			"table2": {
				Name:       "table2",
				SchemaName: "schema2",
				DistributionKey: []qdb.DistributionKeyEntry{
					{
						Column: "id",
					},
				},
			},
		},
	})
	assert.NoError(err)
	err = db.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	statements, err := db.CreateKeyRange(ctx, (&kr.KeyRange{
		ShardID:      "sh1",
		Distribution: distribution,
		ID:           "krid1",
		LowerBound:   []any{int64(11)},
		ColumnTypes:  []string{qdb.ColumnTypeInteger},
	}).ToDB())
	if err != nil {
		return nil, err
	}
	if err = db.ExecNoTransaction(ctx, statements); err != nil {
		return nil, err
	}

	shardMapping := map[string]*topology.DataShard{
		"sh1": {ID: "sh1"},
		"sh2": {ID: "sh2"},
	}
	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(shardMapping), false, nil, qdb.DefaultMaxTxnSize)

	router, err := qrouter.NewProxyRouter(topology.TopMgrFromMap(shardMapping), lc, nil, &config.QRouter{}, nil, getIdentityMngr(lc), metricRegistry)

	return router, err
}

func TestCheckTableIsRoutable(t *testing.T) {
	type tcase struct {
		query string
		err   error
	}
	assert := assert.New(t)
	router, err := prepareTestCheckTableIsRoutable(t)
	assert.NoError(err)

	ctx := context.Background()
	for nn, tt := range []tcase{
		{
			query: "create table table1 (id int)",
			err:   nil,
		},
		{
			query: "create table table1 (id1 int)",
			err:   fmt.Errorf("create table stmt ignored: no matching distribution found"),
		},
		{
			query: "create table schema2.table2 (id int, dat varchar)",
			err:   nil,
		},
		{
			query: "create table schema2.table2Err (id int, dat varchar)",
			err:   fmt.Errorf("distribution for relation \"schema2.table2Err\" not found"),
		},
	} {
		stmt, _, err := lyx.Parse(tt.query)
		assert.NoError(err)
		switch node := stmt[0].(type) {
		case *lyx.CreateTable:
			actualErr := planner.CheckRelationIsRoutable(ctx, router.Mgr(), node)
			if tt.err == nil {
				assert.NoError(actualErr, "case #%d", nn)
			} else {
				assert.Error(actualErr, "case #%d", nn)
			}
		default:
			assert.NoError(fmt.Errorf("no create statement"))
		}
	}
}
