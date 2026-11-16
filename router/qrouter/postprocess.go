package qrouter

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/engine"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/tupleslot"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rerrors"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/pg-sharding/spqr/router/server"
	"github.com/pg-sharding/spqr/router/xproto"
)

func (qr *ProxyQrouter) addLimitToPlan(
	_ context.Context,
	rm *rmeta.RoutingMetadataContext,
	p plan.Plan,
) (plan.Plan, error) {
	spqrlog.Zero.Debug().
		Msgf("plan select limit postprocessing %+v", p)

	switch stmt := rm.Stmt.(type) {
	case *lyx.Select:
		if stmt.Limit == nil {
			return p, nil
		}

		limitVal, offsetVal := int64(-1), int64(0)
		selectLim, ok := stmt.Limit.(*lyx.SelectLimit)
		if !ok {
			return nil, rerrors.NewComplexQueryError()
		}

		if selectLim.LimitOption == lyx.LIMIT_OPTION_WITH_TIES {
			/* no support */
			return p, nil
		}
		if selectLim.LimitCount != nil {
			q, ok := selectLim.LimitCount.(*lyx.AExprIConst)
			if !ok || q.Value < 0 {
				return p, nil
			}
			limitVal = q.Value
		}
		if selectLim.LimitOffset != nil {
			q, ok := selectLim.LimitOffset.(*lyx.AExprIConst)
			if !ok || q.Value < 0 {
				return p, nil
			}
			offsetVal = q.Value
		}
		if limitVal < 0 && selectLim.LimitOffset == nil {
			return p, nil
		}

		retSlice := &plan.VirtualPlan{
			TTS: &tupleslot.TupleTableSlot{},
		}
		var scatterSlice *plan.ScatterPlan
		switch v := p.(type) {
		case *plan.ScatterPlan:
			if v.RunF != nil && selectLim.LimitOffset != nil {
				return nil, rerrors.NewComplexQueryError()
			}
			scatterSlice = v
			retSlice.SubPlan = v
		case *plan.VirtualPlan:
			if selectLim.LimitOffset == nil {
				return p, nil
			}
			var ok bool
			scatterSlice, ok = v.SubPlan.(*plan.ScatterPlan)
			if !ok {
				return p, nil
			}
			retSlice = v
		default:
			return p, nil
		}

		suffix := ""
		if selectLim.LimitOffset != nil {
			loc := selectLim.OffsetLoc
			if selectLim.CountLoc != lyx.ParseLocUnknown && selectLim.CountLoc < loc {
				loc = selectLim.CountLoc
			}
			suffix = rm.Query[loc:]
			tokens := lyx.NewStringTokenizer(suffix)
			for token := tokens.LexT(); token != 0; token = tokens.LexT() {
				switch token {
				case lyx.LIMIT, lyx.OFFSET, lyx.ICONST, lyx.ALL, lyx.TSEMICOLON:
				default:
					return nil, rerrors.NewComplexQueryError()
				}
			}
		}
		if !scatterSlice.HasOverwriteQuery() {
			if !strings.HasSuffix(rm.Query, suffix) {
				return nil, rerrors.NewComplexQueryError()
			}
			scatterSlice.SetCommonOverwriteQuery(strings.TrimSuffix(rm.Query, suffix))
		} else if scatterSlice.OverwriteQueryIsCommon() {
			query := scatterSlice.CommonOverwriteQuery
			if !strings.HasSuffix(query, suffix) {
				return nil, rerrors.NewComplexQueryError()
			}
			scatterSlice.SetCommonOverwriteQuery(strings.TrimSuffix(query, suffix))
		} else {
			queries := make(map[string]string, len(scatterSlice.ExecTargets))
			for _, sh := range scatterSlice.ExecTargets {
				query, ok := scatterSlice.OverwriteQuery[sh.Name]
				if !ok {
					query = rm.Query
				}
				if !strings.HasSuffix(query, suffix) {
					return nil, rerrors.NewComplexQueryError()
				}
				queries[sh.Name] = strings.TrimSuffix(query, suffix)
			}
			scatterSlice.SetOverwriteQueries(queries)
		}

		applyLimit := func() {
			retSlice.TTS.Raw = retSlice.TTS.Raw[min(offsetVal, int64(len(retSlice.TTS.Raw))):]
			if limitVal >= 0 && int64(len(retSlice.TTS.Raw)) > limitVal {
				retSlice.TTS.Raw = retSlice.TTS.Raw[:limitVal]
			}
		}
		if run := scatterSlice.RunF; run != nil && retSlice == p {
			scatterSlice.RunF = func(serv server.Server) error {
				if err := run(serv); err != nil {
					return err
				}
				applyLimit()
				return nil
			}
			return retSlice, nil
		}
		scatterSlice.RunF = func(serv server.Server) error {
			spqrlog.Zero.Debug().Msg("run bottom-level plan slice")
			for _, sh := range serv.Datashards() {
				if !slices.ContainsFunc(scatterSlice.ExecTargets, func(el kr.ShardKey) bool {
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
						if len(retSlice.TTS.Desc) == 0 {
							retSlice.TTS.Desc = xproto.CopyFieldDescriptions(v.Fields)
						}
					case *pgproto3.ErrorResponse:
						errmsg = v
					case *pgproto3.DataRow:

						if limitVal < 0 || int64(len(retSlice.TTS.Raw))-offsetVal < limitVal {
							retSlice.TTS.Raw = append(retSlice.TTS.Raw, xproto.CopyByteSlices(v.Values))
						}

					default:
						/* All ok? */
					}
				}
			}

			applyLimit()
			return nil
		}

		return retSlice, nil
	}
	return p, nil
}

func (qr *ProxyQrouter) addSortToPlan(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	p plan.Plan,
) (plan.Plan, error) {
	/* No point in cluster-wide sorting */
	if len(p.ExecutionTargets()) == 1 {
		return p, nil
	}

	switch v := p.(type) {
	case *plan.VirtualPlan:
		switch stmt := rm.Stmt.(type) {
		case *lyx.Select:
			/* sort keys in reverse order for correct multi-key ORDER BY */
			for i := len(stmt.SortClause) - 1; i >= 0; i-- {
				sb, ok := stmt.SortClause[i].(*lyx.SortBy)
				if !ok {
					continue
				}
				var err error
				v.TTS.Raw, err = engine.ProcessOrderBy(v.TTS.Raw, v.TTS.Desc.GetColumnsMap(), sb)
				if err != nil {
					return nil, err
				}
			}
		}
		return p, nil
	}

	scatterSlice, ok := p.(*plan.ScatterPlan)

	if !ok {
		return p, nil
	}

	spqrlog.Zero.Debug().
		Msgf("plan select sort postprocessing %+v", p)

	switch stmt := rm.Stmt.(type) {
	case *lyx.Select:
		/* This currently support sorting for one column. */
		for _, n := range stmt.SortClause {
			switch sb := n.(type) {
			case *lyx.SortBy:
				colRef, ok := sb.Node.(*lyx.ColumnRef)

				if !ok {
					return p, nil
				}
				/* We can sort by column reference only if we know type of column.
				* For now, all we know in advance is type of distribution column. */
				relationFQN, err := rm.ResolveRelationByAlias(colRef.TableAlias, colRef.ColName)
				if err != nil || relationFQN == nil {
					/* We can receive `complex query` error from ResolveRelationByAlias.
					* log it and ignore */
					spqrlog.Zero.
						Error().
						Str("alias", colRef.TableAlias).
						Err(err).Msg("failed to resolve relation by alias")
					return p, nil
				}

				d, err := rm.GetRelationDistribution(ctx, relationFQN)
				if err != nil {
					return nil, err
				}
				r, ok := d.TryGetRelation(relationFQN)
				if !ok {
					return p, nil
				}
				tp, ok := r.GetDistributionKeyColumnType(d, colRef.ColName)
				if !ok {
					return p, nil
				}

				/* TODO: refactor this */
				if tp != qdb.ColumnTypeVarchar && tp != qdb.ColumnTypeVarcharHashed && tp != qdb.ColumnTypeVarcharDeprecated {
					return p, nil
				}
				columnOff := -1
				for i, tle := range stmt.TargetList {
					switch cf := tle.(type) {
					case *lyx.ColumnRef:
						if cf.ColName == colRef.ColName {
							columnOff = i
						}
					}
				}

				/* XXX: error out here? */
				if columnOff == -1 {
					return p, nil
				}

				/* Okay, we are ready for result post-processing sort.*/

				retSlice := &plan.VirtualPlan{
					TTS: &tupleslot.TupleTableSlot{},
				}

				retSlice.SubPlan = scatterSlice
				scatterSlice.SetCommonOverwriteQuery(rm.Query)

				scatterSlice.RunF = func(serv server.Server) error {
					spqrlog.Zero.Debug().Msg("run bottom-level plan slice")
					for _, sh := range serv.Datashards() {
						if !slices.ContainsFunc(scatterSlice.ExecTargets, func(el kr.ShardKey) bool {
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
								if len(retSlice.TTS.Desc) == 0 {
									retSlice.TTS.Desc = xproto.CopyFieldDescriptions(v.Fields)
								}
							case *pgproto3.ErrorResponse:
								errmsg = v
							case *pgproto3.DataRow:
								retSlice.TTS.Raw = append(retSlice.TTS.Raw, xproto.CopyByteSlices(v.Values))
							default:
								/* All ok? */
							}
						}
					}

					retSlice.TTS.Raw, err = engine.ProcessOrderBy(retSlice.TTS.Raw, retSlice.TTS.Desc.GetColumnsMap(), sb)
					if err != nil {
						return err
					}

					return nil
				}

				return retSlice, nil
			default:
				/* ??? */
			}
		}

	}

	return p, nil
}

func createPostProcAgg(name string, args []lyx.Node) (engine.AggregateState, *spqrerror.SpqrError) {
	/* That's okay. */
	if !engine.EngineV2AggregateFunction(name) {
		return nil,
			spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
				"not supported query aggregate function")
	}
	aggState, err := engine.CreateAggregate(name, args)
	if err != nil {
		return nil, err
	}
	return aggState, nil
}

func groupByIncludesDistributionKey(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	stmt *lyx.Select,
) (bool, error) {
	if stmt.WithClause != nil || stmt.LArg != nil || stmt.RArg != nil || stmt.Distinct ||
		len(stmt.FromClause) != 1 || len(stmt.SortClause) != 0 || stmt.Limit != nil ||
		len(rm.Rels) != 1 || len(rm.RoutableRels) != 1 {
		return false, nil
	}

	rv, ok := stmt.FromClause[0].(*lyx.RangeVar)
	if !ok {
		return false, nil
	}

	relation := rfqn.RelationFQNFromRangeRangeVar(rv)
	if _, ok := rm.RoutableRels[*relation]; !ok {
		return false, nil
	}

	groupBy, ok := stmt.GroupBy.(*lyx.GroupBy)
	if !ok {
		return false, nil
	}

	groupedColumns := make(map[string]struct{}, len(groupBy.GroupByList))
	for _, expr := range groupBy.GroupByList {
		column, ok := expr.(*lyx.ColumnRef)
		if !ok {
			continue
		}
		if column.TableAlias != "" {
			tableName := rv.Alias
			if tableName == "" {
				tableName = rv.RelationName
			}
			if column.TableAlias != tableName {
				continue
			}
		}
		groupedColumns[column.ColName] = struct{}{}
	}

	distribution, err := rm.GetRelationDistribution(ctx, relation)
	if err != nil {
		return false, err
	}
	distributedRelation, ok := distribution.TryGetRelation(relation)
	if !ok || len(distributedRelation.DistributionKey) == 0 {
		return false, nil
	}

	for _, key := range distributedRelation.DistributionKey {
		if key.Column == "" {
			return false, nil
		}
		if _, ok := groupedColumns[key.Column]; !ok {
			return false, nil
		}
	}

	return true, nil
}

func (qr *ProxyQrouter) addAggregateToPlan(
	ctx context.Context,
	rm *rmeta.RoutingMetadataContext,
	p plan.Plan,
) (plan.Plan, error) {

	/* Immediately return if no actual work to do*/
	if len(p.ExecutionTargets()) <= 1 {
		return p, nil
	}

	/* Detect trivial aggregate for post-processing */

	switch stmt := rm.Stmt.(type) {
	case *lyx.Select:
		if stmt.GroupBy != nil {
			localGroupBy, err := groupByIncludesDistributionKey(ctx, rm, stmt)
			if err != nil {
				return nil, err
			}
			if localGroupBy {
				return p, nil
			}
			return nil,
				spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
					"in-router postprocessing for GROUP BY aggregate is not yet supported").
					Hint("turn __spqr__allow_postprocessing to off to retrieve underlaying data rows")
		}

		anyAgg := false
		/* XXX: sic! best effort fast-check only, will not detect complex SQL with non-top-level-query aggregates */
		for _, tle := range stmt.TargetList {
			expr := tle
			if rt, ok := tle.(*lyx.ResTarget); ok {
				expr = rt.Value
			}
			switch q := expr.(type) {
			case *lyx.FuncApplication:
				/* thats ok */
				if engine.EngineV2AggregateFunction(q.Name) {
					if q.Distinct {
						return nil, spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
							"in-router postprocessing for DISTINCT aggregate is not supported")
					}
					anyAgg = true
				}
			case *lyx.SubLink:
				if engine.EngineV2AggregateFunction(strings.ToLower(string(q.Type))) {
					anyAgg = true
				}
			case *lyx.AExprNot:
				if sublink, ok := q.Arg.(*lyx.SubLink); ok && sublink.Type == lyx.ExistsSubLink {
					anyAgg = true
				}
			default:
			}
		}

		/* We are good as-is */
		if !anyAgg {
			return p, nil
		}

		aggStates := make([]engine.AggregateState, 0)
		var aggregateErr error

		/* Current implementation restriction is
		all-aggregate in query result relation target list or its negation. Check that.  */
		for i, tle := range stmt.TargetList {
			switch q := tle.(type) {
			case *lyx.FuncApplication:

				state, err := createPostProcAgg(q.Name, q.Args)
				if err != nil {
					return nil, err.
						Detail(fmt.Sprintf("target list entry index %d, function name %s", i, q.Name))
				}

				aggStates = append(aggStates, state)

			case *lyx.SubLink:

				state, err := createPostProcAgg(string(q.Type), nil)
				if err != nil {
					return nil, err.
						Detail(fmt.Sprintf("target list entry index %d, sublink %s", i, string(q.Type)))
				}

				aggStates = append(aggStates, state)

			case *lyx.AExprNot:
				/* XXX: SPQR currently dispatches shard aggregate queries as-is,
				so beware that we cannot perform smart in-router postprocessing here */

				sublink, ok := q.Arg.(*lyx.SubLink)
				if !ok || sublink.Type != lyx.ExistsSubLink {
					return nil,
						spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
							"malformed query for aggregate: unexpected non-aggregate function in target list").
							Detail(fmt.Sprintf("target list entry index %d, type %T", i, q))
				}
				/* XXX: change to generic create agg using agg function here */
				aggStates = append(aggStates, engine.NewBoolAndAggregate())
			default:
				/* everything else is unexpected */
				return nil,
					spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
						"malformed query for aggregate: unexpected non-aggregate function in target list").
						Detail(fmt.Sprintf("target list entry index %d, type %T", i, q))
			}
		}

		scatterSlice, ok := p.(*plan.ScatterPlan)

		if !ok {
			return nil, spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED,
				"non-scatter subquery is not supported in post-process aggregate").
				Hint("turn __spqr__allow_postprocessing to off to retrieve underlaying data rows")
		}

		retSlice := &plan.VirtualPlan{
			TTS: &tupleslot.TupleTableSlot{},
		}

		retSlice.SubPlan = scatterSlice

		scatterSlice.SetCommonOverwriteQuery(rm.Query)

		scatterSlice.RunF = func(serv server.Server) error {
			spqrlog.Zero.Debug().Msg("run bottom-level plan slice")
			for _, sh := range serv.Datashards() {
				if !slices.ContainsFunc(scatterSlice.ExecTargets, func(el kr.ShardKey) bool {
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
						if len(retSlice.TTS.Desc) == 0 {
							retSlice.TTS.Desc = xproto.CopyFieldDescriptions(v.Fields)

							for i, agg := range aggStates {
								if err := agg.Init(int(v.Fields[i].DataTypeOID)); err != nil && aggregateErr == nil {
									aggregateErr = err
								}
							}
						}
					case *pgproto3.ErrorResponse:
						errmsg = v
					case *pgproto3.DataRow:
						if aggregateErr != nil {
							continue
						}
						for i, agg := range aggStates {
							if err := agg.Aggregate(v.Values[i]); err != nil {
								aggregateErr = err
								break
							}
						}
					default:
						/* All ok? */
					}
				}
			}
			if aggregateErr != nil {
				return aggregateErr
			}

			datRow := make([][]byte, len(aggStates))
			for i, agg := range aggStates {
				if value := agg.Finalize(); value != nil {
					datRow[i] = []byte(fmt.Sprintf("%+v", value))
				}
			}
			retSlice.TTS.Raw = append(retSlice.TTS.Raw, datRow)

			return nil
		}

		return retSlice, nil

	default:
		return p, nil
	}
}
