package qrouter

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/engine"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/hashfunction"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/planopts"
	"github.com/pg-sharding/spqr/pkg/prepstatement"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/tupleslot"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/qdb"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/router/planner"
	"github.com/pg-sharding/spqr/router/rerrors"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/pg-sharding/spqr/router/server"
	"github.com/pg-sharding/spqr/router/twopc"
	"github.com/pg-sharding/spqr/router/virtual"
	"github.com/pg-sharding/spqr/router/xproto"

	"github.com/pg-sharding/lyx/lyx"
)

func (qr *ProxyQrouter) planFromNode(ctx context.Context, rm *rmeta.RoutingMetadataContext, node lyx.FromClauseNode) (plan.Plan, error) {
	spqrlog.Zero.Debug().
		Type("node-type", node).
		Msg("planning from node")

	var p plan.Plan

	switch q := node.(type) {
	case *lyx.RangeVar:

		/* XXX: nothing, everything checked during analyze stage */

	case *lyx.JoinExpr:
		if tmp, err := qr.planFromNode(ctx, rm, q.Rarg); err != nil {
			return nil, err
		} else {
			p = plan.Combine(p, tmp)
		}
		if tmp, err := qr.planFromNode(ctx, rm, q.Larg); err != nil {
			return nil, err
		} else {
			p = plan.Combine(p, tmp)
		}

	case *lyx.SubSelect:
		return qr.planQueryV1(ctx, rm, q.Arg)
	default:
		// other cases to consider
		// lateral join, natural, etc
	}

	return p, nil
}
func (qr *ProxyQrouter) planFromClauseList(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext, clause []lyx.FromClauseNode) (plan.Plan, error) {

	var p plan.Plan

	for _, node := range clause {
		tmp, err := qr.planFromNode(ctx, rm, node)
		if err != nil {
			return nil, err
		}
		p = plan.Combine(p, tmp)
	}

	return p, nil
}

func (qr *ProxyQrouter) pullupSublist(s *lyx.Select) ([]lyx.Node, error) {

	tlist := s.TargetList

	if len(s.FromClause) != 1 {
		return tlist, nil
	}

	replaceIndx := -1
	for i, n := range tlist {
		switch n.(type) {
		case *lyx.AExprEmpty:
			if replaceIndx != -1 {
				return tlist, nil
			}
			replaceIndx = i
		}
	}

	switch sRv := s.FromClause[0].(type) {
	case *lyx.SubSelect:
		switch ss := (sRv.Arg).(type) {
		case *lyx.Select:
			tl, err := qr.pullupSublist(ss)
			if err != nil {
				return nil, err
			}

			if replaceIndx != -1 {
				tlist = slices.Replace(tlist, replaceIndx, replaceIndx+1, tl...)
			}

			offsets := map[string]int{}
			for i, tle := range tl {
				switch t := tle.(type) {
				case *lyx.ResTarget:
					offsets[t.Name] = i
				}
			}
			for i, tle := range tlist {
				switch t := tle.(type) {
				case *lyx.ColumnRef:
					off, ok := offsets[t.ColName]
					if !ok {
						return tlist, nil
					}
					tlist[i] = tl[off]
				}
			}

			return tlist, nil
		}

		return tlist, nil
	default:
		return tlist, nil
	}
}

func (qr *ProxyQrouter) planInsertV1(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	stmt *lyx.Insert, qualName *rfqn.RelationFQN) (plan.Plan, error) {

	p, err := planner.PlanWithClause(ctx, rm, qr, stmt.WithClause)
	if err != nil {
		return nil, err
	}
	selectStmt := stmt.SubSelect
	if selectStmt == nil {
		return p, nil
	}

	if _, ok := selectStmt.(*lyx.Select); ok {
		seen := map[lyx.Node]bool{}
	valuesSource:
		for source := selectStmt; source != nil; {
			if seen[source] {
				break
			}
			seen[source] = true
			switch sourceStmt := source.(type) {
			case *lyx.Select:
				if len(sourceStmt.TargetList) != 1 || len(sourceStmt.FromClause) != 1 ||
					len(sourceStmt.WithClause) != 0 || sourceStmt.GroupBy != nil ||
					len(sourceStmt.SortClause) != 0 || sourceStmt.Limit != nil || sourceStmt.Distinct || sourceStmt.Op != "" {
					break valuesSource
				}
				if _, ok := sourceStmt.TargetList[0].(*lyx.AExprEmpty); !ok {
					break valuesSource
				}
				if sourceStmt.Where != nil {
					if _, ok := sourceStmt.Where.(*lyx.AExprEmpty); !ok {
						break valuesSource
					}
				}
				switch from := sourceStmt.FromClause[0].(type) {
				case *lyx.SubSelect:
					source = from.Arg
				case *lyx.RangeVar:
					cte, ok := rm.CteNames[from.RelationName]
					if !ok || from.SchemaName != "" {
						break valuesSource
					}
					source = cte.SubQuery
				default:
					break valuesSource
				}
			case *lyx.ValueClause:
				ds, err := rm.GetRelationDistribution(ctx, qualName)
				if err != nil {
					return nil, err
				}
				if ds.Id == distributions.REPLICATED {
					break valuesSource
				}
				selectStmt = sourceStmt
				break valuesSource
			default:
				break valuesSource
			}
		}
	}

	var routingList [][]lyx.Node

	switch subS := selectStmt.(type) {
	case *lyx.Select:

		subPlan, _ := qr.planQueryV1(ctx, rm, subS)
		p = plan.Combine(p, subPlan)

		if len(subS.FromClause) == 1 {

			switch sRv := subS.FromClause[0].(type) {

			case *lyx.RangeVar:

				var ds *distributions.Distribution
				var err error

				if ds, err = rm.GetRelationDistribution(ctx, qualName); err != nil {
					return nil, err
				}

				/* Omit distributed relations */
				if ds.Id == distributions.REPLICATED {
					break
				}

				insertColsPos, _, err := planner.ProcessInsertFromSelectOffsets(ctx, stmt, rm)
				if err != nil {
					return nil, err
				}

				cols := ds.GetRelation(qualName).GetDistributionKeyColumnNames()

				var routeCC *lyx.ColumnRef

			tle_loop:
				for i, colRef := range subS.TargetList {
					switch cc := colRef.(type) {
					case *lyx.ColumnRef:

						/* Check if this is actual sharding column reference.
						* Currently, only single-column case is supported.
						 */
						if !slices.Contains(cols, stmt.Columns[i]) {
							spqrlog.Zero.Debug().Str("column name", cc.ColName).Msg("skip column reference")
							continue
						}

						/* Found tle which can be used to route query, do it right away.
						* XXX: should be carefully reject confusion here? */

						routeCC = cc
						break tle_loop
					}
				}

				if routeCC == nil {
					/* lyx.RangeVar case */
					break
				}

				auxKey := rmeta.AuxValuesKey{
					CTEName:    sRv.RelationName,
					ColRefName: routeCC.ColName,
				}

				if v, ok := rm.AuxValues[auxKey]; ok {

					rList := [][]lyx.Node{}
					for _, vv := range v {
						/* XXX: ugly hack. We want this list size to match insert columns*/
						inner := []lyx.Node{}
						for range len(insertColsPos) {
							inner = append(inner, vv)
						}
						rList = append(rList, inner)
					}

					shs, err := planner.PlanDistributedRelationForKeys(ctx, rList, rm, insertColsPos, qualName)
					if err != nil {
						return nil, err
					}
					for _, sh := range shs {
						if sh.Name != shs[0].Name {
							if subS.Limit != nil {
								limit := subS.Limit.(*lyx.SelectLimit)
								loc := limit.CountLoc
								if loc == lyx.ParseLocUnknown {
									loc = limit.OffsetLoc
								}
								return nil, rerrors.NewComplexQueryError().Pos(int32(utf8.RuneCountInString(rm.Query[:loc]) + 1))
							}

							/* try to rewrite, but only for simple protocol */
							if len(rm.ParamRefs) == 0 {
								for {
									parent, ok := rm.AuxValuesParent[auxKey]
									if !ok {
										break
									}
									auxKey = parent
								}
								cte, ok := rm.CteNames[auxKey.CTEName]
								if !ok {
									return nil, rerrors.NewComplexQueryError()
								}
								values, ok := cte.SubQuery.(*lyx.ValueClause)
								if !ok {
									return nil, rerrors.NewComplexQueryError()
								}
								return planner.RewriteDistributedRelWithValues(rm.Query, values, shs, false)
							}

							return nil, rerrors.NewComplexQueryError()
						}
					}
					if len(shs) > 0 {
						p = plan.Combine(p, &plan.ShardDispatchPlan{
							ExecTarget:         shs[0],
							TargetSessionAttrs: config.TargetSessionAttrsRW,
						})
					}
					return p, nil
				}
			}
		}

		/* try target list, check if
		* this target list has sharding column for some insert (...) */

		/* record all values from tl */

		pulledTList, err := qr.pullupSublist(subS)
		if err != nil {
			return nil, err
		}
		routingList = [][]lyx.Node{pulledTList}

		if rs, err := rm.IsReferenceRelation(ctx, qualName); err != nil {
			return nil, err
		} else if rs {
			rel, err := rm.Mgr.GetReferenceRelation(ctx, qualName)
			if err != nil {
				return nil, err
			}
			if len(rel.ColumnSequenceMapping) == 0 {
				// ok
				if p == nil {
					return &plan.ScatterPlan{
						ExecTargets: rel.ListStorageRoutes(),
					}, nil
				}

				// XXX: todo - check that sub select is not doing anything insane
				switch p.(type) {
				case *plan.VirtualPlan, *plan.ScatterPlan, *plan.RandomDispatchPlan:
					if stmt.Returning != nil {
						routes := rel.ListStorageRoutes()
						filterShard := kr.ShardKey{}
						if len(routes) > 0 {
							filterShard = routes[0]
						}
						return &plan.DataRowCustomProcess{
							Plan: &plan.ScatterPlan{
								BasePlan: plan.BasePlan{
									H: planopts.PlanOpts{
										ResultRelationIsRef: false,
									},
								},
								ExecTargets: rel.ListStorageRoutes(),
							},
							CustomRowProcess: plan.RowFilter(filterShard),
						}, nil
					}
					return &plan.ScatterPlan{
						BasePlan: plan.BasePlan{
							H: planopts.PlanOpts{
								ResultRelationIsRef: false,
							},
						},
						ExecTargets: rel.ListStorageRoutes(),
					}, nil
				default:
					return nil, rerrors.NewComplexQueryError()
				}
			}
			return nil, rerrors.NewComplexQueryError()
		} else {

			insertColsPos, _, err := planner.ProcessInsertFromSelectOffsets(ctx, stmt, rm)
			if err != nil {
				return nil, err
			}

			shs, err := planner.PlanDistributedRelationForKeys(ctx, routingList, rm, insertColsPos, qualName)
			if err != nil {
				return nil, err
			}

			for _, sh := range shs {
				if sh.Name != shs[0].Name {
					return nil, rerrors.NewComplexQueryError()
				}
			}
			if len(shs) > 0 {
				p = plan.Combine(p, &plan.ShardDispatchPlan{
					ExecTarget:         shs[0],
					TargetSessionAttrs: config.TargetSessionAttrsRW,
				})
			}
			return p, nil
		}

	case *lyx.ValueClause:
		/* record all values from values scan */
		routingList = subS.Values

		if rs, err := rm.IsReferenceRelation(ctx, qualName); err != nil {
			return nil, err
		} else if rs {
			/* If reference relation, use planner v2 */
			p, err := planner.PlanReferenceRelationInsertValues(ctx, rm, stmt.Columns, qualName, subS, qr.idRangeCache)

			if err != nil {
				return nil, err
			}
			if stmt.Returning != nil {
				rel, err := rm.Mgr.GetReferenceRelation(ctx, qualName)
				if err != nil {
					return nil, err
				}
				filterShard := kr.ShardKey{}
				if routes := rel.ListStorageRoutes(); len(routes) > 0 {
					filterShard = routes[0]
				}
				return &plan.DataRowCustomProcess{
					Plan:             p,
					CustomRowProcess: plan.RowFilter(filterShard),
				}, nil
			}
			return p, nil
		} else {
			insertColsPos, _, err := planner.ProcessInsertFromSelectOffsets(ctx, stmt, rm)
			if err != nil {
				return nil, err
			}

			shs, err := planner.PlanDistributedRelationForKeys(ctx, routingList, rm, insertColsPos, qualName)
			if err != nil {
				return nil, err
			}
			/* XXX: give change for engine v2 to rewrite queries */
			for _, sh := range shs {
				if sh.Name != shs[0].Name {
					/* try to rewrite,
					* but only for simple protocol or unparametrized xproto */
					if len(rm.ParamRefs) == 0 {
						return planner.RewriteDistributedRelBatchInsert(rm.Query, subS, shs)
					}
					return nil, rerrors.NewComplexQueryError()
				}
			}

			if len(shs) > 0 {
				p = plan.Combine(p, &plan.ShardDispatchPlan{
					ExecTarget:         shs[0],
					TargetSessionAttrs: config.TargetSessionAttrsRW,
				})
			}
			return p, nil
		}

	default:
		return p, nil
	}
}

// TODO : unit tests
// May return nil routing state here - thats ok
func (qr *ProxyQrouter) planQueryV1(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	qstmt lyx.Node) (plan.Plan, error) {

	if qstmt == nil {
		return nil, nil
	}

	switch stmt := qstmt.(type) {
	case *lyx.Select:

		var p plan.Plan

		/* We cannot route SQL statements without a FROM clause. However, there are a few cases to consider. */
		if len(stmt.FromClause) == 0 && (stmt.LArg == nil || stmt.RArg == nil) && stmt.WithClause == nil {
			var err error

			p, err = planner.PlanTargetList(ctx, rm, qr, stmt)
			if err != nil {
				return nil, err
			}
		}
		/*
		 * Then try to route  both branches
		 */

		if tmp, err := qr.planQueryV1(ctx, rm, stmt.LArg); err != nil {
			return nil, err
		} else {
			p = plan.Combine(p, tmp)
		}

		if tmp, err := qr.planQueryV1(ctx, rm, stmt.RArg); err != nil {
			return nil, err
		} else {
			p = plan.Combine(p, tmp)
		}

		tmp, err := planner.PlanWithClause(ctx, rm, qr, stmt.WithClause)
		if err != nil {
			return nil, err
		}

		p = plan.Combine(p, tmp)

		// collect table alias names, if any
		// for single-table queries, process as usual
		if tmp, err := qr.planFromClauseList(ctx, rm, stmt.FromClause); err != nil {
			return nil, err
		} else {
			p = plan.Combine(p, tmp)
		}

		p, err = applyWhere(p, stmt.Where)
		if err != nil {
			return nil, err
		}

		return p, nil

	case *lyx.Insert:

		rf, ok := stmt.TableRef.(*lyx.RangeVar)

		if !ok {
			return nil, rerrors.NewComplexQueryError()
		}

		qualName := rfqn.RelationFQNFromRangeRangeVar(rf)

		p, err := qr.planInsertV1(ctx, rm, stmt, qualName)
		if err != nil {
			return nil, err
		}

		if p != nil && len(p.ExecutionTargets()) == 0 {
			return nil, spqrerror.Newf(spqrerror.SPQR_ROUTING_ERROR, "failed to build insert plan")
		}

		/* plan one slice per unique index */
		iisMP, err := rm.Mgr.ListRelationIndexes(ctx, qualName)
		if err != nil {
			return nil, err
		}

		if len(iisMP) == 0 {
			/* simple case */
			return p, nil
		}

		iis := make([]*distributions.UniqueIndex, 0)
		iisSet := make(map[string]struct{})

		for _, is := range iisMP {
			if _, ok := iisSet[is.ID]; !ok {
				iis = append(iis, is)
				iisSet[is.ID] = struct{}{}
			}
		}

		sort.Slice(iis, func(a, b int) bool {
			return iis[a].ID < iis[b].ID
		})

		/* Okay, we are requested to INSERT
		* into distributed relation, which has unique indexes */

		/* for now, only simple queries */
		if stmt.WithClause != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		if stmt.Returning != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		/* we will have inital sql as bottom-level slice, because we need to
		* know which tuples actually got inserted */

		execTargets := p.ExecutionTargets()

		sliceInsert := &plan.ScatterPlan{
			ExecTargets:    execTargets,
			OverwriteQuery: map[string]string{},
		}

		/* rewrite initial query adding insert */

		rewriteQuery, err := planner.RewriteDistributedRelInsertForIndexes(rm.Query, iis)
		if err != nil {
			return nil, err
		}

		for _, et := range execTargets {
			sliceInsert.OverwriteQuery[et.Name] = rewriteQuery
		}

		cntVal := 0
		colValues := map[string][][]byte{}

		sliceInsert.RunF = func(serv server.Server) error {
			spqrlog.Zero.Debug().Msg("run bottom-level insert slice")
			for _, sh := range serv.Datashards() {
				if !slices.ContainsFunc(sliceInsert.ExecTargets, func(el kr.ShardKey) bool {
					return sh.Name() == el.Name
				}) {
					continue
				}

				var errmsg *pgproto3.ErrorResponse
			shLoop:
				for {
					msg, err := serv.ReceiveShard(sh.ID())
					if err != nil {
						return err
					}

					switch v := msg.(type) {
					case *pgproto3.ReadyForQuery:
						if v.TxStatus == byte(txstatus.TXERR) {
							return fmt.Errorf("failed to run inner slice, tx status error: %s", errmsg.Message)
						}

						break shLoop
					case *pgproto3.RowDescription:
						/* we already know it */
					case *pgproto3.ErrorResponse:
						errmsg = v
					case *pgproto3.DataRow:
						cntVal++
						ind := 0
						for _, is := range iis {
							for _, col := range is.Columns {
								colValues[col] = append(colValues[col],
									slices.Clone(v.Values[ind]))
								ind++
							}
						}
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		retPlan := sliceInsert

		ds, err := rm.GetRelationDistribution(ctx, qualName)
		if err != nil {
			return nil, err
		}

		krs, err := rm.Mgr.ListKeyRanges(ctx, ds.Id)
		if err != nil {
			return nil, err
		}

		distributedRelation, ok := ds.TryGetRelation(qualName)
		if !ok {
			return nil, spqrerror.NewByCode(spqrerror.SPQR_OBJECT_NOT_EXIST)
		}

		for _, is := range iis {

			nRetPlan := &plan.ScatterPlan{
				SubSlice:       retPlan,
				OverwriteQuery: map[string]string{},
			}

			nRetPlan.PrepareRunF = func() error {
				spqrlog.Zero.Debug().Msgf("creating query map using tuples: %+v", colValues)

				iniTemplate := fmt.Sprintf("INSERT INTO %s (%s) VALUES ", is.ID, strings.Join(is.Columns, ", "))
				values := make([][][]byte, len(is.Columns))
				checkLen := -1
				for i, col := range is.Columns {
					values[i] = colValues[col]
					if checkLen == -1 {
						checkLen = len(values[i])
					}
					if checkLen != len(values[i]) {
						return fmt.Errorf("number of values differs per column")
					}
				}
				for i := range values[0] {
					routingTuple := make([]any, len(distributedRelation.DistributionKey))

					hf, err := hashfunction.HashFunctionByName(distributedRelation.DistributionKey[0].HashFunction)
					if err != nil {
						return err
					}

					acc := []byte{}
					valsStr := make([]string, len(values))
					for j := range values {
						valsStr[j] = string(values[j][i])
						hashVal, err := hashfunction.ApplyNonIdentHashFunctionOnStringRepr(values[j][i],
							is.ColTypes[i], hf)

						if err != nil {
							spqrlog.Zero.Debug().Err(err).Msg("failed to apply hash function")
							return err
						}

						acc = append(acc, hashfunction.EncodeUInt64(uint64(hashVal))...)
					}

					routingTuple[0], err = hashfunction.ApplyHashFunction(acc, qdb.ColumnTypeVarcharHashed, hf)
					if err != nil {
						return err
					}

					// check where this tuple should go
					tupleExecTarget, err := rm.DeparseKeyWithRangesInternal(ctx, routingTuple, krs)
					if err != nil {
						return err
					}

					/* okay, we know where this tuple should arrive. */

					if qry, ok := nRetPlan.OverwriteQuery[tupleExecTarget.Name]; ok {
						nRetPlan.OverwriteQuery[tupleExecTarget.Name] = qry + "( " + strings.Join(valsStr, ", ") + " )"
					} else {
						nRetPlan.OverwriteQuery[tupleExecTarget.Name] = iniTemplate + "( " + strings.Join(valsStr, ", ") + " )"
					}
				}

				spqrlog.Zero.Debug().Msgf("created query map %+v", nRetPlan.OverwriteQuery)

				for et := range nRetPlan.OverwriteQuery {
					nRetPlan.ExecTargets = append(nRetPlan.ExecTargets,
						kr.ShardKey{
							Name: et,
						})
				}

				return nil
			}

			nRetPlan.RunF = func(serv server.Server) error {
				for _, sh := range serv.Datashards() {
					if !slices.ContainsFunc(nRetPlan.ExecTargets, func(el kr.ShardKey) bool {
						return sh.Name() == el.Name
					}) {
						continue
					}

					var errmsg *pgproto3.ErrorResponse
				shLoop:
					for {
						msg, err := serv.ReceiveShard(sh.ID())
						if err != nil {
							return err
						}

						switch v := msg.(type) {
						case *pgproto3.ReadyForQuery:
							if v.TxStatus == byte(txstatus.TXERR) {
								return fmt.Errorf("failed to run inner slice, tx status error: %s", errmsg.Message)
							}

							break shLoop
						case *pgproto3.RowDescription:
							/* we already know it */
						case *pgproto3.ErrorResponse:
							errmsg = v
						default:
							/* All ok? */
						}
					}
				}

				return nil
			}

			retPlan = nRetPlan
		}

		spqrlog.Zero.Debug().Msgf("created multi-insert sliced plan %+v", retPlan)

		return &plan.VirtualPlan{
			OverwriteCC: &pgproto3.CommandComplete{
				CommandTag: fmt.Appendf(nil, "INSERT 0 %d", cntVal),
			},
			SubPlan: retPlan,
		}, nil

	case *lyx.Update:

		p, err := planner.PlanWithClause(ctx, rm, qr, stmt.WithClause)
		if err != nil {
			return nil, err
		}

		clause := stmt.Where
		if clause == nil {
			return nil, nil
		}

		switch q := stmt.TableRef.(type) {
		case *lyx.RangeVar:

			qualName := rfqn.RelationFQNFromRangeRangeVar(q)

			if d, err := rm.GetRelationDistribution(ctx, qualName); err != nil {
				return nil, err
			} else if d.Id == distributions.REPLICATED {
				/* Here we do not check for v2 engine. Reference relation is
				* already v2 feature, so if client chooses to execute queries with that,
				* then client is ready for >= v2. */
				plr := planner.PlannerV2{}

				tmp, err := plr.PlanDistributedQuery(ctx, rm, stmt, true)
				if err != nil {
					return nil, err
				}
				p = plan.Combine(p, tmp)
				p.Opts().ResultRelationIsRef = true
				return p, nil
			}

			/* Delete from relation - does it have any reverse index attached? */

			/* plan one slice per unique index */
			iisMP, err := rm.Mgr.ListRelationIndexes(ctx, qualName)
			if err != nil {
				return nil, err
			}

			if len(iisMP) == 0 {
				/* simple case */
				return p, nil
			}

			return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)

		default:
			return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)
		}

	case *lyx.Delete:

		p, err := planner.PlanWithClause(ctx, rm, qr, stmt.WithClause)
		if err != nil {
			return nil, err
		}

		clause := stmt.Where
		if clause == nil {
			return nil, nil
		}

		switch q := stmt.TableRef.(type) {
		case *lyx.RangeVar:

			qualName := rfqn.RelationFQNFromRangeRangeVar(q)

			if d, err := rm.GetRelationDistribution(ctx, qualName); err != nil {
				return nil, err
			} else if d.Id == distributions.REPLICATED {
				if rm.SPH.EnhancedMultiShardProcessing() {
					plr := planner.PlannerV2{}

					tmp, err := plr.PlanDistributedQuery(ctx, rm, stmt, true)
					if err != nil {
						return nil, err
					}
					p = plan.Combine(p, tmp)
					p.Opts().ResultRelationIsRef = true
					return p, nil
				}
				return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)
			}

			/* Delete from relation - does it have any reverse index attached? */

			/* plan one slice per unique index */
			iisMP, err := rm.Mgr.ListRelationIndexes(ctx, qualName)
			if err != nil {
				return nil, err
			}

			if len(iisMP) == 0 {
				/* simple case */
				return p, nil
			}

			return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)
		default:
			return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)
		}

	}

	return nil, nil
}

func (qr *ProxyQrouter) CatalogDispatchPlan(seed int) *plan.ShardDispatchPlan {
	rs := qr.DataShardsRoutes()

	return &plan.ShardDispatchPlan{
		ExecTarget: rs[seed%len(rs)],
	}
}

func applyWhere(p plan.Plan, where lyx.Node) (plan.Plan, error) {
	if where == nil {
		return p, nil
	}
	if vp, ok := p.(*plan.VirtualPlan); ok {
		var err error
		vp.TTS, err = engine.FilterRows(vp.TTS, where)
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (qr *ProxyQrouter) routeSelect(ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	qs *lyx.Select) (plan.Plan, error) {

	/* Special case for `select __spqr__show('obj')`, or other purely virtual functions */

	if len(qs.FromClause) == 0 {
		if len(qs.TargetList) == 1 {

			p, err := planner.RetrieveTuples(
				ctx,
				rm,
				qr,
				qs.TargetList[0],
				nil)
			if err != nil {
				return nil, err
			}

			if p != nil {
				return applyWhere(p, qs.Where)
			}
		}
	} else if len(qs.FromClause) == 1 {
		/* Special case for `select * from __spqr__show('obj')` */

		switch q := qs.FromClause[0].(type) {
		case *lyx.SubSelect:
			p, err := planner.RetrieveTuples(ctx, rm, qr, q.Arg, engine.ExtractProjectionColumns(qs.TargetList))
			if err != nil {
				return nil, err
			}
			if p != nil {
				return applyWhere(p, qs.Where)
			}
		default:
			break
		}
	}

	/*
	 *  Sometimes we have problems with some cases. For example, if a client
	 *  tries to access information schema AND other relation in same TX.
	 *  We are unable to serve this properly.
	 *  But if this is a catalog-only query, we can route it to any shard.
	 */
	hasInfSchema, onlyCatalog, anyCatalog, hasOtherSchema := false, true, false, false

	for rqfn := range rm.Rels {
		if strings.HasPrefix(strings.ToLower(rqfn.RelationName), "pg_") {
			anyCatalog = true
		} else {
			onlyCatalog = false
		}
		if rqfn.SchemaName == "information_schema" {
			hasInfSchema = true
		} else {
			hasOtherSchema = true
		}
	}

	if onlyCatalog && anyCatalog {
		return qr.CatalogDispatchPlan(rm.SPH.GetCatalogSeed()), nil
	}
	if hasInfSchema && hasOtherSchema {
		return nil, rerrors.ErrInformationSchemaCombinedQuery
	}
	if hasInfSchema {
		return &plan.RandomDispatchPlan{}, nil
	}

	return qr.planQueryV1(ctx, rm, qs)
}

// Returns state, is read-only flag and err if any
func (qr *ProxyQrouter) RouteWithRules(ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	stmt lyx.Node) (plan.Plan, error) {
	if stmt == nil {
		// empty statement
		return &plan.RandomDispatchPlan{}, nil
	}

	/*
	* Currently, deparse only first query from multi-statement query msg (Enhance)
	 */

	/* TODO: delay this until step 2. */

	/*
	 * Step 1: traverse query tree and deparse mapping from
	 * columns to their values (either constant or expression).
	 * Note that exact (routing) value of (sharding) column may not be
	 * known after this phase, as it can be Parse Step of Extended proto.
	 */

	switch qs := stmt.(type) {

	/* TDB: comments? */
	case *lyx.Insert:

		return qr.planQueryV1(ctx, rm, stmt)

	case *lyx.Select:

		return qr.routeSelect(ctx, rm, qs)

	case *lyx.Delete, *lyx.Update:
		// UPDATE and/or DELETE, COPY stmts, which
		// would be routed with their WHERE clause
		return qr.planQueryV1(ctx, rm, stmt)

	case *lyx.ExplainStmt:
		return qr.RouteWithRules(ctx, rm, qs.Query)
	default:
		return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED)
	}
}

func (qr *ProxyQrouter) PostProcessPlan(ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	p plan.Plan) (plan.Plan, error) {

	switch v := p.(type) {
	case *plan.DataRowCustomProcess:
		sp, err := qr.PostProcessPlan(ctx, rm, v.Plan)
		if err != nil {
			return nil, err
		}

		/* XXX: Can we do better? */

		return &plan.DataRowCustomProcess{
			Plan:                    sp,
			OpaqueInfo:              v.OpaqueInfo,
			CustomRowProcess:        v.CustomRowProcess,
			PrepareCustomRowProcess: v.PrepareCustomRowProcess,
		}, err
	case *plan.ShardDispatchPlan:
		return v, nil
	case *plan.VirtualPlan:
		return v, nil
	case *plan.RandomDispatchPlan:
		return v, nil
	case *plan.CopyPlan:
		/* Convert to dispatchable plan */
		return &plan.ScatterPlan{
			ExecTargets: qr.DataShardsRoutes(),
		}, nil
	case *plan.ScatterPlan:
		if v.ExecTargets == nil {
			v.ExecTargets = qr.DataShardsRoutes()
		}

		/* XXX: assert that DDL is executed on all shards. */
		if v.IsDDL || v.Forced {
			return v, nil
		}

		if rm.SPH.EnhancedMultiShardProcessing() {
			var err error
			if v.SubPlan == nil && v.OverwriteQuery == nil {
				switch rm.Stmt.(type) {
				case *lyx.Select:
				default:
					/* XXX: very dirty hack */
					/* Top level plan */

					plr := planner.PlannerV2{}

					v.SubPlan, err = plr.PlanDistributedQuery(ctx, rm, rm.Stmt, true)
					if err != nil {
						return nil, err
					}
				}
			}
			return v, nil
		}

		/*
		* Here we have a chance for advanced multi-shard query processing.
		* Try to build distributed plan, else scatter-out.
		 */
		guc, err := rm.SPH.FindStrGUC(session.SPQR_DEFAULT_ROUTE_BEHAVIOUR)
		if err != nil {
			return nil, err
		}

		switch strings.ToUpper(guc.Get(rm.SPH)) {
		case "BLOCK":
			return nil, spqrerror.NewByCode(spqrerror.SPQR_QUERY_BLOCKED)
		case "ALLOW":
			fallthrough
		default:
			if rm.IsRO() {
				/* TODO: config options for this */
				return v, nil
			}
			return nil, spqrerror.NewByCode(spqrerror.SPQR_NO_DATASHARD)
		}
	default:
		return nil, rerrors.NewComplexQueryError()
	}
}

func (qr *ProxyQrouter) plannerV1(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
) (plan.Plan, error) {

	p, err := rm.GetPrePlan(ctx)
	if err != nil {
		return nil, err
	}

	/* Top level plan */
	tmp, err := qr.RouteWithRules(ctx, rm, rm.Stmt)
	if err != nil {
		return nil, err
	}

	p = plan.Combine(p, tmp)

	tmp, err = rm.RouteByTuples(ctx, rm.SPH.GetTsa(), qr.DataShardsRoutes())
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

	return p, nil
}

func (qr *ProxyQrouter) planSPQRCTID(
	_ context.Context,
	rm *rmeta.RoutingMetadataContext) (plan.Plan, error) {

	stmt := rm.Stmt

	switch q := stmt.(type) {
	case *lyx.Select:
		if len(q.FromClause) != 0 {
			return nil, rerrors.NewComplexQueryError()
		}
		if q.WithClause != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		if q.LArg != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		if q.RArg != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		if len(q.TargetList) != 1 {
			return nil, rerrors.NewComplexQueryError()
		}

		tle := q.TargetList[0]

		relation := ""

		switch f := tle.(type) {
		case *lyx.FuncApplication:

			if f.Name != virtual.VirtualCTID {
				return nil, rerrors.NewComplexQueryError()
			}
			if len(f.Args) != 1 {
				return nil, rerrors.NewComplexQueryError()
			}

			switch v := f.Args[0].(type) {
			case *lyx.ParamRef:
				queryParamsFormatCodes, err := prepstatement.GetParams(rm.SPH.BindParamFormatCodes(), rm.SPH.BindParams())
				if err != nil {
					return nil, err
				}

				sVal, err := rm.ResolveTypedParamRef(queryParamsFormatCodes, int(v.Number-1), qdb.ColumnTypeVarchar)
				if err != nil {
					return nil, err
				}

				val, ok := sVal.(string)
				if !ok {
					return nil, rerrors.NewComplexQueryError()
				}
				relation = val

			case *lyx.AExprSConst:
				relation = v.Value
			default:
				return nil, rerrors.NewComplexQueryError()
			}

		default:
			return nil, rerrors.NewComplexQueryError()
		}

		scanPlan := &plan.ScatterPlan{
			OverwriteQuery: map[string]string{},
			ExecTargets:    qr.DataShardsRoutes(),
		}

		for _, sh := range scanPlan.ExecTargets {
			scanPlan.OverwriteQuery[sh.Name] = fmt.Sprintf("TABLE %s", relation)
		}

		tts := &tupleslot.TupleTableSlot{}

		scanPlan.RunF = func(serv server.Server) error {
			for _, sh := range serv.Datashards() {
				var errmsg *pgproto3.ErrorResponse
			shLoop:
				for {
					msg, err := serv.ReceiveShard(sh.ID())
					if err != nil {
						return err
					}

					switch v := msg.(type) {
					case *pgproto3.ReadyForQuery:
						if v.TxStatus == byte(txstatus.TXERR) {
							return fmt.Errorf("failed to run inner slice, tx status error: %s", errmsg.Message)
						}

						break shLoop
					case *pgproto3.RowDescription:
						if tts.Desc == nil {
							tts.Desc = []pgproto3.FieldDescription{
								engine.TextOidFD(virtual.VirtualCTID),
							}

							for _, fd := range v.Fields {
								tts.Desc = append(tts.Desc, pgproto3.FieldDescription{
									Name:                 fd.Name,
									TableOID:             fd.TableOID,
									TableAttributeNumber: fd.TableAttributeNumber,
									DataTypeOID:          fd.DataTypeOID,
									DataTypeSize:         fd.DataTypeSize,
									TypeModifier:         fd.TypeModifier,
									Format:               fd.Format,
								})
							}

						}
					case *pgproto3.ErrorResponse:
						errmsg = v
					case *pgproto3.DataRow:
						vals := xproto.CopyByteSlices(v.Values)

						vals = append([][]byte{fmt.Appendf(nil, "shard %s", sh.Name())}, vals...)

						tts.Raw = append(tts.Raw, vals)
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		return &plan.VirtualPlan{
			TTS:     tts,
			SubPlan: scanPlan,
		}, nil
	default:
		return nil, rerrors.NewComplexQueryError()
	}
}

func (qr *ProxyQrouter) planSplitUpdate(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext) (plan.Plan, error) {

	/*
	* Here we want to support distribution column update,
	* i.e. UPDATE <rel> SET <col> = <value> WHERE <col> = <old value>.
	* There can be more that one row which WHERE clause returns.
	* If we allowed do plan split-update, there are still some restrictions.
	* First of all, reject query planing if it has CTE.
	* Also we do not yet support returning for now.
	 */

	stmt := rm.Stmt

	switch q := stmt.(type) {
	case *lyx.Update:

		if q.WithClause != nil {
			return nil, rerrors.NewComplexQueryError()
		}
		if q.Returning != nil {
			return nil, rerrors.NewComplexQueryError()
		}

		var distribCols []string
		var d *distributions.Distribution
		var r *distributions.DistributedRelation
		var ok bool

		var rqdn *rfqn.RelationFQN

		switch tr := q.TableRef.(type) {
		case *lyx.RangeVar:
			rqdn = rfqn.RelationFQNFromRangeRangeVar(tr)

			var err error
			d, err = rm.GetRelationDistribution(ctx, rqdn)
			if err != nil {
				return nil, err
			}

			r, ok = d.TryGetRelation(rqdn)
			if !ok {
				/* We are updating non-distributed relation */
				return nil, nil
			}
			distribCols = r.GetDistributionKeyColumnNames()

			if len(distribCols) != 1 {
				/* TODO: multi-column support here */
				return nil, rerrors.NewComplexQueryError()
			}

		default:
			return nil, rerrors.NewComplexQueryError()
		}

		var et kr.ShardKey

		/* inner plan */

		inp, err := qr.plannerV1(ctx, rm)
		if err != nil {
			return nil, err
		}

		/* cleanup temporal state */

		/* XXX: introduce Reset() and use */
		rm.ParamRefs = map[rfqn.RelationFQN]map[string][]int{}
		rm.Exprs = map[rfqn.RelationFQN]map[string][]any{}

		for _, c := range q.SetClause {
			switch rt := c.(type) {
			case *lyx.ResTarget:
				if rt.Name == distribCols[0] {

					if _, err := rm.ProcessConstExprOnRFQN(rqdn, rt.Name, rt.Value); err != nil {
						return nil, err
					}

					queryParamsFormatCodes, err := prepstatement.GetParams(rm.SPH.BindParamFormatCodes(), rm.SPH.BindParams())
					if err != nil {
						return nil, err
					}

					krs, err := rm.Mgr.ListKeyRanges(ctx, d.Id)
					if err != nil {
						return nil, err
					}

					hf, err := hashfunction.HashFunctionByName(r.DistributionKey[0].HashFunction)
					if err != nil {
						return nil, err
					}

					/* len should be one */
					compositeKey := make([]any, len(r.DistributionKey))

					valList, err := rm.ResolveValue(rqdn, rt.Name, queryParamsFormatCodes)

					if err != nil {
						/* Is this ok? */
						return nil, err
					}

					if len(valList) != 1 {
						/* should not happen */
						return nil, rerrors.NewComplexQueryError()
					}

					compositeKey[0], err = hashfunction.ApplyHashFunction(valList[0], d.ColTypes[0], hf)

					if err != nil {
						return nil, err
					}

					currroute, err := rm.DeparseKeyWithRangesInternal(ctx, compositeKey, krs)
					if err != nil {
						spqrlog.Zero.Debug().Interface("composite key", compositeKey).Err(err).Msg("encountered the route error")
						return nil, err
					}

					et = currroute
				}
			default:
				return nil, rerrors.NewComplexQueryError()
			}
		}

		/* Our top-level plan will be single-shard slice
		* which should be executed where <col> = <value> locates. */
		rPlan := &plan.ShardDispatchPlan{
			ExecTarget: et,
		}

		deleteSliceExecTargets := inp.ExecutionTargets()

		if len(deleteSliceExecTargets) == 1 && deleteSliceExecTargets[0].Name == et.Name {
			return rPlan, nil
		}

		guc, err := rm.SPH.FindBoolGUC(session.SPQR_ALLOW_SPLIT_UPDATE)
		if err != nil {
			return nil, err
		}

		if !guc.Get(rm.SPH) {
			return nil, spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "updating distribution column is not yet supported")
		}

		/* okay, go through all execution targets of sub-plan
		* and do query rewrite: we want do DELETE old tuples on source shards
		* as part of split-update. */

		delQuery, err := planner.RewriteUpdateToDelete(rm.Query, rqdn)
		if err != nil {
			return nil, err
		}

		/* Our real rewrite query would be
		*COPY (delete statement RETURNING *) TO STDOUT BINARY.
		 **/

		copyQuery := fmt.Sprintf(`COPY (%s RETURNING *) TO STDOUT BINARY`, delQuery)

		deleteSubplan := &plan.ScatterPlan{
			OverwriteQuery: map[string]string{},
			ExecTargets:    deleteSliceExecTargets,
		}

		for _, et := range deleteSliceExecTargets {
			deleteSubplan.OverwriteQuery[et.Name] = copyQuery
		}

		/* Also define run function */

		copyData := make([]pgproto3.CopyData, 0)

		deleteSubplan.RunF = func(serv server.Server) error {
			for _, sh := range serv.Datashards() {

				var errmsg *pgproto3.ErrorResponse

				if !slices.ContainsFunc(deleteSliceExecTargets, func(el kr.ShardKey) bool {
					return sh.Name() == el.Name
				}) {
					continue
				}
			shLoop:
				for {
					msg, err := serv.ReceiveShard(sh.ID())
					if err != nil {
						return err
					}

					switch v := msg.(type) {
					case *pgproto3.ReadyForQuery:
						if v.TxStatus == byte(txstatus.TXERR) {
							return fmt.Errorf("failed to run inner slice, tx status error: %s", errmsg.Message)
						}

						break shLoop
					case *pgproto3.ErrorResponse:
						errmsg = v
					case *pgproto3.CopyData:
						copyData = append(copyData, *v)
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		/* This is pretty ugly, fix it someday */
		insertSubplan := &plan.ScatterPlan{
			ExecTargets: []kr.ShardKey{et},
			OverwriteQuery: map[string]string{
				et.Name: fmt.Sprintf(`COPY "%s" FROM STDIN BINARY`, rqdn.String()),
			},
			RunF: func(serv server.Server) error {

				targetShardId := uint(0)
				for _, sh := range serv.Datashards() {
					if sh.Name() == et.Name {
						targetShardId = sh.ID()
					}
				}

				var errmsg *pgproto3.ErrorResponse

				for _, msg := range copyData {
					if err := serv.SendShard(&msg, et); err != nil {
						return err
					}
				}

				if err := serv.SendShard(&pgproto3.CopyDone{}, et); err != nil {
					return err
				}

				for {
					msg, err := serv.ReceiveShard(targetShardId)
					if err != nil {
						return err
					}

					switch v := msg.(type) {
					case *pgproto3.ReadyForQuery:
						if v.TxStatus == byte(txstatus.TXERR) {
							return fmt.Errorf("failed to run inner slice, tx status error: %s", errmsg.Message)
						}

						return nil
					case *pgproto3.ErrorResponse:
						errmsg = v
					default:
						/* All ok? */
					}
				}
			},
		}

		/* Workflow is
		* COPY (DELETE) -> COPY FROM STDIN -> UPDATE on destination shard
		 */

		insertSubplan.SubSlice = deleteSubplan

		rPlan.SP = insertSubplan

		return rPlan, nil

	default:
		return nil, rerrors.NewComplexQueryError()
	}

}

func (qr *ProxyQrouter) PlanQueryExtended(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext) (plan.Plan, error) {

	p, err := rm.ResolveRouteHint(ctx)
	if err != nil {
		return nil, err
	}

	if p != nil {
		return p, nil
	}

	utilityPlan, err := planner.PlanUtility(ctx, rm, rm.Stmt, qr.cfg.ForbidDirectShardQueries || qr.cfg.UseSPQRGuard)

	if err != nil {
		return nil, err
	}

	if utilityPlan != nil {
		return utilityPlan, nil
	}

	/* TODO: support more cases */
	if rm.IsSPQRCTID {
		return qr.planSPQRCTID(ctx, rm)
	}

	if rm.IsSplitUpdate {
		return qr.planSplitUpdate(ctx, rm)
	}

	peGuc, _ := rm.SPH.FindStrGUC(session.SPQR_PREFERRED_ENGINE)
	if peGuc.Get(rm.SPH) == planner.EnhancedEngineVersion {

		plr := planner.PlannerV2{}

		p, err = plr.PlanDistributedQuery(ctx, rm, rm.Stmt, true)
		if err != nil {
			return nil, err
		}
	} else {
		/* Top level plan */
		p, err = qr.plannerV1(ctx, rm)
		if err != nil {
			return nil, err
		}
	}

	/* If we planned to read in-flight chunk data, add double-check plan nodes to plan */
	if len(rm.RecheckKeyRange) != 0 {
		if err := planner.AdjustPlanStateForFluxAccess(rm, p); err != nil {
			return nil, err
		}
	}

	/* Should we use 2pc? */
	if rm.HasReferenceRelUpdate {
		guc, err := rm.SPH.FindBoolGUC(session.SPQR_ALLOW_AUTOPROTECT_2PC)
		if err != nil {
			return nil, err
		}
		if guc.Get(rm.SPH) {
			rm.SPH.SetCommitStrategy(twopc.CommitStrategy2pc)
		}
	}

	/* Postprocessing time. XXX: Adjust multishard select query for aux values case. */

	if err := planner.AdjustPlanStateForAutoLinearize(rm, p); err != nil {
		return nil, err
	}

	p, err = planner.AdjustPlanForJoins(ctx, rm, p)
	if err != nil {
		return nil, err
	}

	/* Okay, we got some plan. If case of multishard processing,
	* fix bogus limit support, if enabled. */

	guc, err := rm.SPH.FindBoolGUC(session.SPQR_ALLOW_POSTPROCESSING)
	if err != nil {
		return nil, err
	}

	if guc.Get(rm.SPH) && !rm.HasOnlyReferenceRels() {

		p, err = qr.addSortToPlan(ctx, rm, p)
		if err != nil {
			return nil, err
		}
		p, err = qr.addLimitToPlan(ctx, rm, p)
		if err != nil {
			return nil, err
		}

		p, err = qr.addAggregateToPlan(ctx, rm, p)
		if err != nil {
			return nil, err
		}
	}

	/* Last chance, try to match DRH on some of existing shards.
	* NB: if you change this, make sure AnalyzeQuery() takes same changes */
	drbGuc, err := rm.SPH.FindStrGUC(session.SPQR_DEFAULT_ROUTE_BEHAVIOUR)
	if err != nil {
		return nil, err
	}
	drb := drbGuc.Get(rm.SPH)
	for _, sh := range qr.DataShardsRoutes() {
		if sh.Name == drb {
			return &plan.ShardDispatchPlan{
				ExecTarget: sh,
			}, nil
		}
	}

	return p, nil
}

func (qr *ProxyQrouter) PlanQueryTopLevel(ctx context.Context, rm *rmeta.RoutingMetadataContext, s lyx.Node) (plan.Plan, error) {
	return qr.planQueryV1(ctx, rm, s)
}

// TODO : unit tests
func (qr *ProxyQrouter) PlanQuery(ctx context.Context, rm *rmeta.RoutingMetadataContext) (plan.Plan, error) {

	if !config.RouterConfig().Qr.AlwaysCheckRules {

		mp := qr.tmgr.Snap()
		if len(mp) == 1 {
			firstShard := ""
			for s := range mp {
				firstShard = s
			}
			spqrlog.Zero.Debug().
				Str("shard", firstShard).
				Msg("forcing single-shard execution for statement")

			return &plan.ShardDispatchPlan{
				ExecTarget: kr.ShardKey{
					Name: firstShard,
				},
				PStmt: rm.Stmt,
			}, nil
		}
	}

	p, err := qr.PlanQueryExtended(ctx, rm)
	if err != nil {
		return nil, err
	}

	/* do init plan logic */
	np, err := qr.PostProcessPlan(ctx, rm, p)
	if err == nil {
		np.SetStmt(rm.Stmt)
	}

	return np, err
}
