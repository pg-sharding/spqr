package relay

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	mockmgr "github.com/pg-sharding/spqr/pkg/mock/meta"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/session/sessiontest"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/qdb"
	mockcl "github.com/pg-sharding/spqr/router/mock/client"
	mockcmgr "github.com/pg-sharding/spqr/router/mock/poolmgr"
	mockqr "github.com/pg-sharding/spqr/router/mock/qrouter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestAbortedTransactionErrorIsolation(t *testing.T) {
	first := &RelayStateImpl{qse: &QueryStateExecutorImpl{txStatus: txstatus.TXERR}}
	_, err := first.ProcQueryAdvancedTx("SELECT 1", nil, false)
	var firstErr *spqrerror.SpqrError
	require.ErrorAs(t, err, &firstErr)
	firstErr = firstErr.Query("SELECT 1")

	second := &RelayStateImpl{qse: &QueryStateExecutorImpl{txStatus: txstatus.TXERR}}
	_, err = second.ProcQueryAdvancedTx("SELECT 2", nil, false)
	var secondErr *spqrerror.SpqrError
	require.ErrorAs(t, err, &secondErr)
	assert.Empty(t, secondErr.InternalQuery)
	secondErr = secondErr.Query("SELECT 2")

	assert.Equal(t, "SELECT 1", firstErr.InternalQuery)
	assert.Equal(t, "SELECT 2", secondErr.InternalQuery)
}

func TestAutoDistributionSetFail(t *testing.T) {

	is := assert.New(t)
	ctrl := gomock.NewController(t)
	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	client := mockcl.NewMockRouterClient(ctrl)
	client.EXPECT().Conn().AnyTimes().Return(nil)
	client.EXPECT().CleanupStatementSet().AnyTimes()

	client.EXPECT().FindStrGUC(session.SPQR_DISTRIBUTION_KEY).AnyTimes().Return(sessiontest.MustFindStrGUC(session.SPQR_DISTRIBUTION_KEY), nil)
	client.EXPECT().ResolveVirtualStringParam(session.SPQR_DISTRIBUTION_KEY, gomock.Any()).AnyTimes().Return("i")

	qr := mockqr.NewMockQueryRouter(ctrl)
	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()
	errNotFoundDistr := spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "distribution \"%s\" not found", "distrNotFound")
	mmgr.EXPECT().GetDistribution(gomock.Any(), "distrNotFound").Return(nil, errNotFoundDistr)

	rst := RelayStateImpl{
		msgBuf:              nil,
		qse:                 NewQueryStateExecutor(nil, mmgr, cmngr, client),
		Qr:                  qr,
		Cl:                  client,
		poolMgr:             cmngr,
		execute:             nil,
		executeMp:           map[string]func(uint32) error{},
		saveBind:            pgproto3.Bind{},
		saveBindNamed:       map[string]*pgproto3.Bind{},
		bindQueryPlan:       nil,
		bindQueryPlanMP:     map[string]plan.Plan{},
		savedPortalDesc:     map[string]*PortalDesc{},
		parseCache:          map[string]ParseCacheEntry{},
		unnamedPortalExists: false,
	}
	ctx := context.Background()
	err := rst.processSpqrHint(ctx, map[string]string{"__spqr__auto_distribution": "distrNotFound"}, false, false)
	is.Error(err)
}

func TestAutoDistributionSetSuccess(t *testing.T) {

	is := assert.New(t)
	ctrl := gomock.NewController(t)
	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	client := mockcl.NewMockRouterClient(ctrl)
	client.EXPECT().Conn().AnyTimes().Return(nil)
	client.EXPECT().CleanupStatementSet().AnyTimes()

	client.EXPECT().FindStrGUC(session.SPQR_DISTRIBUTION_KEY).AnyTimes().Return(sessiontest.MustFindStrGUC(session.SPQR_DISTRIBUTION_KEY), nil)
	client.EXPECT().ResolveVirtualStringParam(session.SPQR_DISTRIBUTION_KEY, gomock.Any()).AnyTimes().Return("i")

	qr := mockqr.NewMockQueryRouter(ctrl)
	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()
	d := distributions.NewDistribution("ds1", []string{qdb.ColumnTypeUinteger})
	mmgr.EXPECT().GetDistribution(gomock.Any(), "ds1").Return(d, nil)

	client.EXPECT().SetAutoDistribution("ds1")

	rst := RelayStateImpl{
		msgBuf:              nil,
		qse:                 NewQueryStateExecutor(nil, mmgr, cmngr, client),
		Qr:                  qr,
		Cl:                  client,
		poolMgr:             cmngr,
		execute:             nil,
		executeMp:           map[string]func(uint32) error{},
		saveBind:            pgproto3.Bind{},
		saveBindNamed:       map[string]*pgproto3.Bind{},
		bindQueryPlan:       nil,
		bindQueryPlanMP:     map[string]plan.Plan{},
		savedPortalDesc:     map[string]*PortalDesc{},
		parseCache:          map[string]ParseCacheEntry{},
		unnamedPortalExists: false,
	}
	ctx := context.Background()
	err := rst.processSpqrHint(
		ctx,
		map[string]string{"__spqr__auto_distribution": "ds1"},
		false, false)
	is.NoError(err)
}

func TestAutoDistributionSetReplicated(t *testing.T) {

	is := assert.New(t)
	ctrl := gomock.NewController(t)
	cmngr := mockcmgr.NewMockPoolMgr(ctrl)

	client := mockcl.NewMockRouterClient(ctrl)
	client.EXPECT().Conn().AnyTimes().Return(nil)
	client.EXPECT().CleanupStatementSet().AnyTimes()
	qr := mockqr.NewMockQueryRouter(ctrl)
	mmgr := mockmgr.NewMockEntityMgr(ctrl)
	qr.EXPECT().Mgr().Return(mmgr).AnyTimes()

	client.EXPECT().SetAutoDistribution(distributions.REPLICATED)

	rst := RelayStateImpl{
		msgBuf:          nil,
		qse:             NewQueryStateExecutor(nil, mmgr, cmngr, client),
		Qr:              qr,
		Cl:              client,
		poolMgr:         cmngr,
		execute:         nil,
		executeMp:       map[string]func(uint32) error{},
		saveBind:        pgproto3.Bind{},
		saveBindNamed:   map[string]*pgproto3.Bind{},
		savedPortalDesc: map[string]*PortalDesc{},
		bindQueryPlan:   nil,
		bindQueryPlanMP: map[string]plan.Plan{},

		parseCache:          map[string]ParseCacheEntry{},
		unnamedPortalExists: false,
	}
	ctx := context.Background()
	err := rst.processSpqrHint(ctx,
		map[string]string{"__spqr__auto_distribution": distributions.REPLICATED},
		false,
		false)

	is.NoError(err)
}
