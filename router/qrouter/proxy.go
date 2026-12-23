package qrouter

import (
	"context"
	"sort"

	"sync/atomic"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/connmgr"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/metrics"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/router/cache"
	"github.com/pg-sharding/spqr/router/planner"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/pg-sharding/spqr/router/statistics"
)

type ProxyQrouter struct {
	planner.QueryPlanner

	ColumnMapping map[string]struct{}
	LocalTables   map[string]struct{}

	tmgr topology.TopologyMgr

	// shards

	cfg *config.QRouter

	mgr            meta.EntityMgr
	csm            connmgr.ConnectionMgr
	schemaCache    *cache.SchemaCache
	idRangeCache   planner.IdentityRouterCache
	metricRegistry *metrics.RouterMetricRegistry

	initialized *atomic.Bool
	ready       *atomic.Bool
}

// AnalyzeQuery implements QueryRouter.
func (qr *ProxyQrouter) AnalyzeQuery(ctx context.Context,
	sph session.SessionParamsHolder,
	rule *config.FrontendRule, query string, stmt lyx.Node, mCache *rmeta.MetadataCache) (*rmeta.RoutingMetadataContext, error) {

	ro := true

	if config.RouterConfig().Qr.AutoRouteRoOnStandby {
		ro = planner.CheckRoOnlyQuery(stmt)
	}

	rm := rmeta.NewRoutingMetadataContext(sph, rule, query, stmt, qr.csm, qr.mgr, mCache)

	rm.SetRO(ro)

	/* If we were not asked for actual query routing, exit */
	if !config.RouterConfig().Qr.AlwaysCheckRules {
		mp := qr.tmgr.Snap()
		if len(mp) == 1 {
			return rm, nil
		}
	}

	guc, err := sph.FindStrGUC(session.SPQR_EXECUTE_ON)
	if err != nil {
		return nil, err
	}
	scatterGuc, err := sph.FindBoolGUC(session.SPQR_SCATTER_QUERY)
	if err != nil {
		return nil, err
	}
	if guc.Get(sph) == "" && !scatterGuc.Get(sph) {
		if planErr := planner.AnalyzeQueryV1(ctx, rm, rm.Stmt); planErr != nil {
			spqrlog.ForClient(sph).Debug().Err(planErr).Err(planErr).Msg("failed to analyze query")

			/* XXX: below is very hacky. We allow to set DRB to shard-name
			* to force execution on specific shard. If so, skip analyze to allow
			* query planner to pin-plan this query. */
			guc, err := rm.SPH.FindStrGUC(session.SPQR_DEFAULT_ROUTE_BEHAVIOUR)
			if err != nil {
				return nil, err
			}
			drb := guc.Get(rm.SPH)
			for _, sh := range qr.DataShardsRoutes() {
				if sh.Name == drb {
					return rm, nil
				}
			}

			return nil, planErr
		}
	}
	return rm, nil
}

// IdRange implements QueryRouter.
func (qr *ProxyQrouter) IdRange() planner.IdentityRouterCache {
	return qr.idRangeCache
}

var _ QueryRouter = &ProxyQrouter{}

func (qr *ProxyQrouter) ValidatePlanReuse(ctx context.Context, rm *rmeta.RoutingMetadataContext) error {
	if stmt, ok := rm.Stmt.(*lyx.Insert); ok {
		if rf, ok := stmt.TableRef.(*lyx.RangeVar); ok {
			iisMP, err := qr.mgr.ListRelationIndexes(ctx, rfqn.RelationFQNFromRangeRangeVar(rf))
			if err != nil {
				return err
			}
			// Reuse skips unique-index dispatch, which is only available with engine v2.
			if len(iisMP) > 0 && !rm.SPH.EnhancedMultiShardProcessing() {
				return spqrerror.New(
					spqrerror.SPQR_NOT_IMPLEMENTED,
					"INSERT into a distributed relation with SPQR unique indexes requires __spqr__engine_v2",
				).Query(rm.Query)
			}
		}
	}

	return nil
}

func (qr *ProxyQrouter) Initialized() bool {
	return qr.initialized.Load()
}

func (qr *ProxyQrouter) Initialize() bool {
	return qr.initialized.Swap(true)
}

func (qr *ProxyQrouter) Ready() bool {
	return qr.ready.Load()
}

func (qr *ProxyQrouter) SetReady(ready bool) {
	qr.ready.Store(ready)
}

func (qr *ProxyQrouter) Mgr() meta.EntityMgr {
	return qr.mgr
}

func (qr *ProxyQrouter) CSM() connmgr.ConnectionMgr {
	return qr.csm
}

func (qr *ProxyQrouter) SchemaCache() *cache.SchemaCache {
	return qr.schemaCache
}

// TODO : unit tests
func (qr *ProxyQrouter) DataShardsRoutes() []kr.ShardKey {

	rv := make([]kr.ShardKey, 0)

	for _, el := range qr.tmgr.Snap() {
		rv = append(rv, kr.ShardKey{
			Name: el.ID,
		})
	}

	sort.Slice(rv, func(i, j int) bool {
		return rv[i].Name < rv[j].Name
	})
	return rv
}

func (qr *ProxyQrouter) MetricRegistry() *metrics.RouterMetricRegistry {
	return qr.metricRegistry
}

var _ planner.QueryPlanner = &ProxyQrouter{}

func NewProxyRouter(tmgr topology.TopologyMgr,
	mgr meta.EntityMgr,
	csm connmgr.ConnectionMgr,
	qcfg *config.QRouter,
	cache *cache.SchemaCache,
	idRangeCache planner.IdentityRouterCache,
	metricRegistry *metrics.RouterMetricRegistry,
) (*ProxyQrouter, error) {

	proxy := &ProxyQrouter{
		initialized:    &atomic.Bool{},
		ready:          &atomic.Bool{},
		cfg:            qcfg,
		mgr:            mgr,
		tmgr:           tmgr,
		csm:            csm,
		schemaCache:    cache,
		idRangeCache:   idRangeCache,
		metricRegistry: metricRegistry,
	}
	proxy.registerMetrics()
	ctx := context.TODO()
	/* XXX: since memqdb is persistent on disk, in some cases, we need to recreate the whole topology.
	* TODO: get this information from the coordinator, not the config.
	 */

	exists, err := mgr.ListShards(ctx)
	if err != nil {
		return nil, err
	}
	skipMp := map[string]struct{}{}
	for _, k := range exists {
		skipMp[k.ID] = struct{}{}
	}

	/* XXX: fix this */
	for k, v := range tmgr.Snap() {
		if _, ok := skipMp[k]; !ok {
			if err := mgr.AddDataShard(ctx, v, true, false); err != nil {
				return nil, err
			}
		}
	}

	return proxy, nil
}

func getTimeBuckets(statType statistics.StatisticsType) map[float64]float64 {
	quantiles := statistics.GetQuantiles()
	result := make(map[float64]float64, len(*quantiles))
	for i := range *quantiles {
		q := (*quantiles)[i]
		result[q] = statistics.GetTotalTimeQuantile(statType, q)
	}
	return result
}

func (qr *ProxyQrouter) registerMetrics() {
	totalConnectionsMetric := &metrics.DynamicCounter{
		Name: metrics.ClientConnectionsTCPTotalName,
		Help: "Current number of client tcp connections",
		Getter: func() float64 {
			return float64(qr.csm.TotalTCPCount())
		},
	}

	activeConnectionsMetric := &metrics.DynamicGauge{
		Name: metrics.ActiveTCPCountName,
		Help: "Current number of active client tcp connections",
		Getter: func() float64 {
			return float64(qr.csm.ActiveTCPCount())
		},
	}

	totalCancelCount := &metrics.DynamicCounter{
		Name: metrics.CancelRequestCountName,
		Help: "Number of requests canceled from client side",
		Getter: func() float64 {
			return float64(qr.csm.TotalCancelCount())
		},
	}
	failedInitCount := &metrics.DynamicCounter{
		Name: metrics.ClientInitFailCountName,
		Help: "Failed client connection initialisation count",
		Getter: func() float64 {
			return float64(qr.csm.FailedInitCount())
		},
	}
	failedAuthCount := &metrics.DynamicCounter{
		Name: metrics.ClientAuthFailCountName,
		Help: "Failed client connection authentication count",
		Getter: func() float64 {
			return float64(qr.csm.FailedAuthCount())
		},
	}

	inboundQueriesTotalMetric := &metrics.DynamicCounter{
		Name: metrics.InboundQueriesTotalName,
		Help: "Number of incoming queries",
		Getter: func() float64 {
			return float64(statistics.GetTotalRequests())
		},
	}
	routerTimeMetric := &metrics.DynamicSummary{
		Name: metrics.RouterTimeSummaryName,
		Help: "Routing latency time quantiles",
		GetSum: func() float64 {
			return statistics.GetRouterTimeTotalSum()
		},
		GetCount: func() uint64 {
			return statistics.GetRouterTimeTotalCount()
		},
		GetQuantiles: func() map[float64]float64 { return getTimeBuckets(statistics.StatisticsTypeRouter) },
	}
	shardTimeMetric := &metrics.DynamicSummary{
		Name: metrics.ShardTimeSummaryName,
		Help: "Shard latency time quantiles",
		GetSum: func() float64 {
			return statistics.GetShardTimeTotalSum()
		},
		GetCount: func() uint64 {
			return statistics.GetShardTimeTotalCount()
		},
		GetQuantiles: func() map[float64]float64 { return getTimeBuckets(statistics.StatisticsTypeShard) },
	}

	qr.metricRegistry.RegisterDynamicCounter(totalConnectionsMetric)
	qr.metricRegistry.RegisterDynamicGauge(activeConnectionsMetric)
	qr.metricRegistry.RegisterDynamicCounter(totalCancelCount)
	qr.metricRegistry.RegisterDynamicCounter(failedInitCount)
	qr.metricRegistry.RegisterDynamicCounter(failedAuthCount)
	qr.metricRegistry.RegisterDynamicCounter(inboundQueriesTotalMetric)
	qr.metricRegistry.RegisterDynamicSummary(routerTimeMetric)
	qr.metricRegistry.RegisterDynamicSummary(shardTimeMetric)
}
