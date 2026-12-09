package frontend_test

import (
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/config"
	mocksh "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/prepstatement"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/session/sessiontest"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/frontend"
	mockcl "github.com/pg-sharding/spqr/router/mock/client"
	mockqr "github.com/pg-sharding/spqr/router/mock/qrouter"
	mocksrv "github.com/pg-sharding/spqr/router/mock/server"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/pg-sharding/spqr/router/route"
	"github.com/pg-sharding/spqr/router/statistics"

	mockmgr "github.com/pg-sharding/spqr/pkg/mock/meta"
	mockcmgr "github.com/pg-sharding/spqr/router/mock/poolmgr"

	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

func TestFrontendSimpleEOF(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	cl := mockcl.NewMockRouterClient(ctrl)
	cl.EXPECT().Conn().AnyTimes().Return(nil)
	qr := mockqr.NewMockQueryRouter(ctrl)

	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	mmgr.EXPECT().DCStateKeeper().AnyTimes().Return(nil)
	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()

	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	cl.EXPECT().ID().AnyTimes().Return(uint(67))

	cl.EXPECT().Usr().AnyTimes().Return("user1")
	cl.EXPECT().DB().AnyTimes().Return("db1")
	cl.EXPECT().Close().Times(1)
	cl.EXPECT().Reset().Times(1)
	cl.EXPECT().Unroute().Times(1)
	cl.EXPECT().Server().AnyTimes()

	cl.EXPECT().Receive().Times(1).Return(nil, io.EOF)

	err := frontend.Frontend(qr, cl, cmngr, nil)

	assert.NoError(err, "")
}

func TestFrontendSimple(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	cl := mockcl.NewMockRouterClient(ctrl)
	cl.EXPECT().Conn().AnyTimes().Return(nil)
	srv := mocksrv.NewMockServer(ctrl)

	qr := mockqr.NewMockQueryRouter(ctrl)
	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	mmgr.EXPECT().DCStateKeeper().AnyTimes().Return(nil)

	frrule := &config.FrontendRule{
		DB:  "db1",
		Usr: "user1",
	}

	/* Misc test init */
	_ = statistics.InitStatisticsStr(nil)
	config.RouterConfig().ForceConnectionCleanup = true
	defer func() {
		config.RouterConfig().ForceConnectionCleanup = false
	}()

	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()
	qr.EXPECT().DataShardsRoutes().Return([]kr.ShardKey{{
		Name: "sh1",
	}}).AnyTimes()

	srv.EXPECT().Datashards().AnyTimes().Return([]shard.ShardHostInstance{})

	srv.EXPECT().TxStatus().AnyTimes()
	srv.EXPECT().UnRouteShard(gomock.Any()).AnyTimes().Return(nil, nil)
	srv.EXPECT().Reset().AnyTimes()

	srv.EXPECT().Name().AnyTimes().Return("serv1")

	srv.EXPECT().AllocateGangMember(gomock.Any(), gomock.Any()).AnyTimes()

	cl.EXPECT().Server().AnyTimes().Return(srv)
	cl.EXPECT().Unroute().AnyTimes()
	cl.EXPECT().FindBoolGUC(gomock.Any()).AnyTimes().Return(sessiontest.MustFindBoolGUC(session.SPQR_LINEARIZE_DISPATCH), nil)
	cl.EXPECT().FindBoolGUC(session.SPQR_MAINTAIN_PARAMS).AnyTimes().Return(sessiontest.MustFindBoolGUC(session.SPQR_MAINTAIN_PARAMS), nil)
	cl.EXPECT().FindStrGUC(session.SPQR_EXECUTE_ON).AnyTimes().Return(sessiontest.MustFindStrGUC(session.SPQR_EXECUTE_ON), nil)
	cl.EXPECT().FindStrGUC(session.SPQR_SHARDING_KEY).AnyTimes().Return(sessiontest.MustFindStrGUC(session.SPQR_SHARDING_KEY), nil)
	cl.EXPECT().FindStrGUC(session.SPQR_DISTRIBUTION_KEY).AnyTimes().Return(sessiontest.MustFindStrGUC(session.SPQR_DISTRIBUTION_KEY), nil)
	cl.EXPECT().ResolveVirtualBoolParam(gomock.Any(), gomock.Any()).AnyTimes().Return(false)
	cl.EXPECT().ResolveVirtualStringParam(session.SPQR_EXECUTE_ON, gomock.Any()).AnyTimes().Return("")
	cl.EXPECT().ResolveVirtualStringParam(session.SPQR_SHARDING_KEY, gomock.Any()).AnyTimes().Return("")
	cl.EXPECT().ResolveVirtualStringParam(session.SPQR_DISTRIBUTION_KEY, gomock.Any()).AnyTimes().Return("")

	cl.EXPECT().CleanupStatementSet().AnyTimes()
	cl.EXPECT().ClosePreparedStatement(gomock.Any()).AnyTimes()

	cl.EXPECT().GetTsa().AnyTimes()
	cl.EXPECT().AllocParams().AnyTimes()

	cl.EXPECT().Usr().AnyTimes().Return("user1")
	cl.EXPECT().DB().AnyTimes().Return("db1")

	cl.EXPECT().BindParams().AnyTimes()

	cl.EXPECT().EnhancedMultiShardProcessing().AnyTimes()

	cl.EXPECT().ID().AnyTimes()

	srv.EXPECT().Cleanup(&config.FrontendRule{PoolRollback: true}).Times(1)
	cl.EXPECT().Close().Times(1)
	cl.EXPECT().Reset().Times(1)
	cl.EXPECT().Rule().AnyTimes().Return(
		frrule,
	)

	cl.EXPECT().ReplyDebugNotice(gomock.Any()).AnyTimes().Return(nil)
	cl.EXPECT().AssignServerConn(gomock.Any()).AnyTimes().Return(nil)

	// reroute on first query in this case
	cmngr.EXPECT().ValidateGangChange(gomock.Any()).AnyTimes().Return(true)

	cmngr.EXPECT().TXEndCB(gomock.Any()).AnyTimes()

	qr.EXPECT().AnalyzeQuery(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&rmeta.RoutingMetadataContext{}, nil).Times(1)

	qr.EXPECT().PlanQuery(gomock.Any(), gomock.Any()).Return(&plan.ShardDispatchPlan{
		ExecTarget: kr.ShardKey{
			Name: "sh1",
		},
	}, nil).Times(1)

	route := route.NewRoute(&config.BackendRule{}, frrule, topology.TopMgrFromMap(map[string]*topology.DataShard{
		"sh1": {},
	}), time.Duration(0) /* never do healthcheck */)

	cl.EXPECT().Route().AnyTimes().Return(route)

	query := &pgproto3.Query{
		String: "SELECT 1",
	}

	cl.EXPECT().Receive().Times(1).Return(query, nil)

	srv.EXPECT().SendShard(query, gomock.Any()).Times(1).Return(nil)

	srv.EXPECT().Receive(gomock.Any()).Times(1).Return(&pgproto3.RowDescription{}, uint(0), nil)
	srv.EXPECT().Receive(gomock.Any()).Times(1).Return(&pgproto3.DataRow{
		Values: [][]byte{
			[]byte(
				"1",
			),
		},
	}, uint(0), nil)

	srv.EXPECT().Receive(gomock.Any()).Times(1).Return(&pgproto3.CommandComplete{
		CommandTag: []byte("SELECT"),
	}, uint(0), nil)
	srv.EXPECT().Receive(gomock.Any()).Times(1).Return(&pgproto3.ReadyForQuery{
		TxStatus: byte(txstatus.TXIDLE),
	}, uint(0), nil)

	// receive this 4 msgs
	cl.EXPECT().Send(gomock.Any()).Times(4).Return(nil)

	cl.EXPECT().Receive().Times(1).Return(nil, io.EOF)

	err := frontend.Frontend(qr, cl, cmngr, nil)

	assert.NoError(err, "")
}

func TestFrontendXProto(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	cl := mockcl.NewMockRouterClient(ctrl)
	cl.EXPECT().Conn().AnyTimes().Return(nil)
	srv := mocksrv.NewMockServer(ctrl)
	sh := mocksh.NewMockShardHostInstance(ctrl)
	qr := mockqr.NewMockQueryRouter(ctrl)
	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	mmgr.EXPECT().DCStateKeeper().AnyTimes().Return(nil)

	frrule := &config.FrontendRule{
		DB:       "db1",
		Usr:      "user1",
		PoolMode: config.PoolModeTransaction,
	}

	/* Misc test init */
	config.RouterConfig().ForceConnectionCleanup = true
	defer func() {
		config.RouterConfig().ForceConnectionCleanup = false
	}()

	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()
	qr.EXPECT().AnalyzeQuery(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().Return(&rmeta.RoutingMetadataContext{}, nil)

	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()

	sh.EXPECT().ID().AnyTimes()

	srv.EXPECT().Name().AnyTimes().Return("serv1")
	srv.EXPECT().TxStatus().AnyTimes()
	// The mock shard is used for protocol messages but is not owned by the route pool.
	srv.EXPECT().UnRouteShard(gomock.Any()).AnyTimes().Return(nil, nil)
	srv.EXPECT().Reset().AnyTimes()

	srv.EXPECT().Datashards().AnyTimes().Return([]shard.ShardHostInstance{
		sh,
	})

	srv.EXPECT().AllocateGangMember(gomock.Any(), gomock.Any()).AnyTimes()

	/* query Router */

	qr.EXPECT().DataShardsRoutes().AnyTimes().Return([]kr.ShardKey{{Name: "sh1"}})

	cl.EXPECT().FindBoolGUC(session.SPQR_MAINTAIN_PARAMS).AnyTimes().Return(sessiontest.MustFindBoolGUC(session.SPQR_MAINTAIN_PARAMS), nil)
	cl.EXPECT().ResolveVirtualBoolParam(session.SPQR_MAINTAIN_PARAMS, gomock.Any()).AnyTimes()

	cl.EXPECT().GetTsa().AnyTimes()
	cl.EXPECT().AllocParams().AnyTimes()
	cl.EXPECT().Unroute().AnyTimes()

	cl.EXPECT().Server().AnyTimes().Return(srv)

	cl.EXPECT().Usr().AnyTimes().Return("user1")
	cl.EXPECT().DB().AnyTimes().Return("db1")

	cl.EXPECT().CleanupStatementSet().AnyTimes()
	cl.EXPECT().ClosePreparedStatement(gomock.Any()).AnyTimes()

	cl.EXPECT().BindParams().AnyTimes()

	cl.EXPECT().ID().AnyTimes()

	srv.EXPECT().Cleanup(&config.FrontendRule{PoolRollback: true}).AnyTimes()
	cl.EXPECT().Close().Times(1)
	cl.EXPECT().Reset().Times(1)
	cl.EXPECT().Rule().AnyTimes().Return(frrule)

	cl.EXPECT().ReplyParseComplete().AnyTimes()

	cl.EXPECT().ReplyDebugNotice(gomock.Any()).AnyTimes().Return(nil)
	cl.EXPECT().AssignServerConn(gomock.Any()).AnyTimes().Return(nil)

	// reroute on first query in this case
	cmngr.EXPECT().ValidateGangChange(gomock.Any()).AnyTimes().Return(true)

	cmngr.EXPECT().TXEndCB(gomock.Any()).AnyTimes()

	route := route.NewRoute(&config.BackendRule{}, frrule,

		topology.TopMgrFromMap(
			map[string]*topology.DataShard{
				"sh1": {},
			}), time.Duration(0) /* never do healthcheck */)

	// route to any route
	cl.EXPECT().Route().AnyTimes().Return(route)

	/* client request simple prep stmt parse */

	cl.EXPECT().Receive().Times(1).Return(&pgproto3.Parse{
		Name:          "stmtcache_1",
		Query:         "select 'Hello, world!'",
		ParameterOIDs: nil,
	}, nil)

	cl.EXPECT().Receive().Times(1).Return(&pgproto3.Describe{
		Name:       "stmtcache_1",
		ObjectType: 'S',
	}, nil)

	cl.EXPECT().Receive().Times(1).Return(&pgproto3.Sync{}, nil)

	def := &prepstatement.PreparedStatementDefinition{
		Name:  "stmtcache_1",
		Query: "select 'Hello, world!'",
	}

	cl.EXPECT().StorePreparedStatement(def).Times(1)
	cl.EXPECT().PreparedStatementDefinitionByName("stmtcache_1").AnyTimes().Return(def)
	cl.EXPECT().PreparedStatementQueryHashByName("stmtcache_1").AnyTimes().Return(uint64(17731273590378676854))

	res := false
	rd := &prepstatement.PreparedStatementDescriptor{}

	sh.EXPECT().HasPrepareStatement(gomock.Any(), gomock.Any()).DoAndReturn(func(any, any) (any, any) {
		return res, rd
	}).AnyTimes()

	sh.EXPECT().StorePrepareStatement(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Do(func(any, any, any, any) {
		res = true
		rd.ParamDesc = &pgproto3.ParameterDescription{}
		rd.RowDesc = &pgproto3.RowDescription{}
	}).AnyTimes()
	/* */

	sh.EXPECT().SHKey().AnyTimes().Return(kr.ShardKey{
		Name: "sh1",
	})

	sh.EXPECT().Send(&pgproto3.Parse{
		Name:          "17731273590378676854",
		Query:         "select 'Hello, world!'",
		ParameterOIDs: nil,
	}).Times(1).Return(nil)

	sh.EXPECT().Send(&pgproto3.Describe{
		Name:       "17731273590378676854",
		ObjectType: 'S',
	}).Times(1).Return(nil)

	sh.EXPECT().Send(&pgproto3.Sync{}).AnyTimes().Return(nil)

	sh.EXPECT().Receive().Times(1).Return(&pgproto3.ParseComplete{}, nil)
	sh.EXPECT().Receive().Times(1).Return(&pgproto3.ParameterDescription{
		ParameterOIDs: nil,
	}, nil)

	sh.EXPECT().Receive().Times(1).Return(&pgproto3.RowDescription{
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
	}, nil)

	sh.EXPECT().Receive().Times(1).Return(&pgproto3.ReadyForQuery{
		TxStatus: byte(txstatus.TXIDLE),
	}, nil)

	// receive this 4 msgs
	cl.EXPECT().Send(gomock.Any()).Times(4).Return(nil)

	cl.EXPECT().Receive().Times(1).Return(nil, io.EOF)

	err := frontend.Frontend(qr, cl, cmngr, nil)

	assert.NoError(err, "")
}
