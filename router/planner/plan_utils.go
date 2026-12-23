package planner

import (
	"context"
	"fmt"
	"math/rand"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/rerrors"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/pg-sharding/spqr/router/rmeta"
	"github.com/pg-sharding/spqr/router/server"
)

func PlanUtility(ctx context.Context, rm *rmeta.RoutingMetadataContext, stmt lyx.Node, setUpSpqrguard bool) (plan.Plan, error) {

	switch node := stmt.(type) {

	/* TDB: comments? */

	case *lyx.VariableSetStmt:
		/* TBD: maybe skip all set stmts? */
		/*
		 * SET x = y etc., do not dispatch any statement to shards, just process this in router
		 */
		return &plan.RandomDispatchPlan{}, nil

	case *lyx.VariableShowStmt:
		/*
		 if we want to reroute to execute this stmt, route to random shard
		 XXX: support intelligent show support, without direct query dispatch
		*/
		return &plan.RandomDispatchPlan{}, nil

	// XXX: need alter table which renames sharding column to non-sharding column check
	case *lyx.CreateSchema:
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil

	case *lyx.DefineStmt:
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil

	case *lyx.CreateExtension:
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil
	case *lyx.Grant:
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil
	case *lyx.CreateTable:
		p, err := PlanCreateTable(ctx, rm, node)
		if err != nil {
			return nil, err
		}
		/*
		 * Disallow to create table which does not contain any sharding column
		 */
		if err := CheckRelationIsRoutable(ctx, rm.Mgr, node); err != nil {
			return nil, err
		}

		if !setUpSpqrguard {
			return &plan.ScatterPlan{
				IsDDL: true,
			}, nil
		}

		isReferenceRel := false
		dsRel := node.TableRv
		if node.PartitionOf != nil {
			dsRel = node.PartitionOf
		}
		rv, ok := dsRel.(*lyx.RangeVar)
		if !ok {
			return nil, spqrerror.New(spqrerror.SPQR_UNEXPECTED, "wrong type of table range var")
		}
		relname := rfqn.RelationFQNFromRangeRangeVar(rv)
		iis, err := rm.Mgr.ListUniqueIndexes(ctx)
		if err != nil {
			return nil, err
		}
		found := false
		for _, is := range iis {
			if is.ID == relname.String() {
				/* this is an index table */
				found = true
				break
			}
		}
		if !found {
			ds, err := rm.Mgr.GetRelationDistribution(ctx, relname)
			if err != nil {
				return nil, err
			}
			if ds.Id == distributions.REPLICATED {
				isReferenceRel = true
			}
		}

		tmpPlan := &plan.ScatterPlan{
			IsDDL:    true,
			SubSlice: p,
			OverwriteCC: &pgproto3.CommandComplete{
				CommandTag: []byte("CREATE TABLE"),
			},
		}

		/* TODO: do we need this? */
		p.RunF = func(serv server.Server) error {
			spqrlog.ForClient(rm.SPH).Debug().Msg("run bottom-level insert slice")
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
					case *pgproto3.ErrorResponse:
						errmsg = v
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}
		rvNode, ok := node.TableRv.(*lyx.RangeVar)
		if !ok {
			// check for setting as well?
			return nil, fmt.Errorf("cannot mark relation in spqrguard: unknown relation name")
		}
		relFQN := rfqn.RelationFQNFromFullName(rvNode.SchemaName, rvNode.RelationName)
		relType := "distributed"
		if isReferenceRel {
			relType = "reference"
		}
		oq := fmt.Sprintf("SELECT spqr_metadata.mark_%s_relation('%s')", relType, relFQN.String())
		if node.IfNotExists {
			oq = fmt.Sprintf("INSERT INTO spqr_metadata.spqr_%s_relations (reloid) VALUES ('%s'::regclass::oid) ON CONFLICT DO NOTHING", relType, relFQN.String())
		}
		shards, err := rm.Mgr.ListShards(ctx)
		if err != nil {
			return nil, err
		}
		targets := make([]kr.ShardKey, len(shards))
		for i, sh := range shards {
			targets[i] = kr.ShardKey{
				Name: sh.ID,
			}
		}
		p.ExecTargets = targets
		p.SetCommonOverwriteQuery(rm.Query)
		tmpPlan.SetCommonOverwriteQuery(oq)

		/* TODO: do we need this? */
		tmpPlan.RunF = func(serv server.Server) error {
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
					case *pgproto3.ErrorResponse:
						/* TODO: add setting for ignoring this error */
						errmsg = v
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		return tmpPlan, nil
	case *lyx.VacuumStmt:
		/* Send vacuum to each shard */
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil

	case *lyx.Cluster:
		/* Send vacuum to each shard */
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil
	case *lyx.CreateIndex:
		/*
		 * Disallow to index on table which does not contain any sharding column
		 */
		// XXX: do it
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil

	case *lyx.DropTable:
		if !setUpSpqrguard {
			return &plan.ScatterPlan{
				IsDDL: true,
			}, nil
		}
		// DROP TABLE, need to modify spqr_metadata

		p := &plan.ScatterPlan{
			IsDDL: true,
		}
		isReferenceRel := false
		tmpPlan := &plan.ScatterPlan{
			IsDDL:    true,
			SubSlice: p,
			OverwriteCC: &pgproto3.CommandComplete{
				CommandTag: []byte("DROP TABLE"),
			},
		}

		/* TODO: do we need this? */
		p.RunF = func(serv server.Server) error {
			spqrlog.ForClient(rm.SPH).Debug().Msg("run bottom-level drop table slice")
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
							return fmt.Errorf("%s", errmsg.Message)
						}

						break shLoop
					case *pgproto3.ErrorResponse:
						errmsg = v
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		/* TODO: do we need this? */
		tmpPlan.RunF = func(serv server.Server) error {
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
							return fmt.Errorf("failed to run DROP TABLE outer slice, tx status error: %s", errmsg.Message)
						}

						break shLoop
					case *pgproto3.ErrorResponse:
						/* TODO: add setting for ignoring this error */
						errmsg = v
					default:
						/* All ok? */
					}
				}
			}

			return nil
		}

		oq := make([]string, 0, len(node.TableRv))

		for _, dsRel := range node.TableRv {
			rv, ok := dsRel.(*lyx.RangeVar)
			if !ok {
				return nil, spqrerror.New(spqrerror.SPQR_UNEXPECTED, "wrong type of table range var")
			}
			relname := rfqn.RelationFQNFromRangeRangeVar(rv)
			iis, err := rm.Mgr.ListUniqueIndexes(ctx)
			if err != nil {
				return nil, err
			}
			found := false
			for _, is := range iis {
				if is.ID == relname.String() {
					/* this is an index table */
					found = true
					break
				}
			}
			if !found {
				ds, err := rm.Mgr.GetRelationDistribution(ctx, relname)
				if err != nil {
					return nil, err
				}
				if ds.Id == distributions.REPLICATED {
					isReferenceRel = true
				}
			}
			relFQN := rfqn.RelationFQNFromFullName(rv.SchemaName, rv.RelationName)
			relType := "distributed"
			if isReferenceRel {
				relType = "reference"
			}
			if node.MissingOk {
				oq = append(oq, fmt.Sprintf("DELETE FROM spqr_metadata.spqr_%s_relations WHERE reloid in (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON c.oid = n.oid WHERE c.relname = '%s' AND n.nspname = '%s')", relType, relFQN.RelationName, relFQN.GetSchema()))
			} else {
				oq = append(oq, fmt.Sprintf("SELECT spqr_metadata.unmark_%s_relation('%s')", relType, relFQN.String()))
			}
		}

		shards, err := rm.Mgr.ListShards(ctx)
		if err != nil {
			return nil, err
		}
		targets := make([]kr.ShardKey, len(shards))
		query := strings.Join(oq, ";")
		for i, sh := range shards {
			targets[i] = kr.ShardKey{
				Name: sh.ID,
			}
		}
		p.ExecTargets = targets
		p.SetCommonOverwriteQuery(query)
		tmpPlan.SetCommonOverwriteQuery(rm.Query)

		return tmpPlan, nil

	case *lyx.Alter, *lyx.Drop, *lyx.Truncate:
		// support simple ddl commands, route them to every chard
		// this is not fully ACID (not atomic at least)
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil
		/*
			 case *pgquery.Node_DropdbStmt, *pgquery.Node_DropRoleStmt:
				 // forbid under separate setting
				 return MultiMatchState{}, nil
		*/
	case *lyx.CreateRole, *lyx.CreateDatabase:
		// forbid under separate setting
		return &plan.ScatterPlan{
			IsDDL: true,
		}, nil
	case *lyx.Delete, *lyx.Update, *lyx.Select, *lyx.Insert, *lyx.ValueClause, *lyx.ExplainStmt:
		/* do not bother with those */
		return nil, nil
	case *lyx.Copy:
		return &plan.CopyPlan{}, nil
	default:
		return nil, spqrerror.NewByCode(spqrerror.SPQR_NOT_IMPLEMENTED).Detail(fmt.Sprintf("%T is not yet supported", stmt))
	}
}

func ProcessInsertFromSelectOffsets(
	ctx context.Context, stmt *lyx.Insert, _ *rmeta.RoutingMetadataContext) (map[string]int, *rfqn.RelationFQN, error) {
	insertCols := stmt.Columns

	spqrlog.FromContext(ctx).Debug().
		Strs("insert columns", insertCols).
		Msg("deparsed insert statement columns")

	var currRFQN *rfqn.RelationFQN

	switch q := stmt.TableRef.(type) {
	case *lyx.RangeVar:

		spqrlog.FromContext(ctx).Debug().
			Str("relname", q.RelationName).
			Str("schemaname", q.SchemaName).
			Msg("deparsed insert statement table ref")

		currRFQN = rfqn.RelationFQNFromRangeRangeVar(q)

		insertColsPos := map[string]int{}
		for i, c := range insertCols {
			insertColsPos[c] = i
		}

		return insertColsPos, currRFQN, nil
	default:
		return nil, nil, rerrors.NewComplexQueryError()
	}
}

func SelectRandomDispatchPlan(routes []kr.ShardKey) (*plan.ShardDispatchPlan, error) {
	if len(routes) == 0 {
		return nil, fmt.Errorf("no routes configured")
	}

	r := routes[rand.Int()%len(routes)]
	if config.RouterConfig().Qr.ExperimentalUnrandomShardDispatch {
		r = routes[0]
	}
	return &plan.ShardDispatchPlan{
		ExecTarget: r,
	}, nil
}

// CheckRelationIsRoutable Given table create statement,
// check if it is routable with some distribution rule
// TODO : unit tests
func CheckRelationIsRoutable(ctx context.Context, mgr meta.EntityMgr, node *lyx.CreateTable) error {
	var err error
	var ds *distributions.Distribution
	var relname *rfqn.RelationFQN

	if node.PartitionOf != nil {
		switch q := node.PartitionOf.(type) {
		case *lyx.RangeVar:
			relname := rfqn.RelationFQNFromRangeRangeVar(q)
			_, err = mgr.GetRelationDistribution(ctx, relname)
			return err
		default:
			return fmt.Errorf("partition of is not a range var")
		}
	}

	switch q := node.TableRv.(type) {
	case *lyx.RangeVar:
		relname = rfqn.RelationFQNFromRangeRangeVar(q)

		/* maybe this is actually reverse index? */

		/* TODO: add proper method to mgr */
		iis, err := mgr.ListUniqueIndexes(ctx)
		if err != nil {
			return err
		}
		for _, is := range iis {
			spqrlog.FromContext(ctx).Debug().Str("name", is.RelationName.String()).Msg("check index")
			if is.ID == relname.String() {
				/* this is an index table */

				/* XXX: TODO - check columns */
				return nil
			}
		}

		ds, err = mgr.GetRelationDistribution(ctx, relname)
		if err != nil {
			return err
		}
		if ds.Id == distributions.REPLICATED {
			return nil
		}
	default:
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "wrong type of table range var")
	}

	entries := make(map[string]struct{})
	/* Collect column entries list from create statement */
	for _, elt := range node.TableElts {
		// hashing function name unneeded for column matching purpose
		switch q := elt.(type) {
		case *lyx.TableElt:
			entries[q.ColName] = struct{}{}
		}
	}
	rel, ok := ds.TryGetRelation(relname)
	if !ok {
		return spqrerror.Newf(spqrerror.SPQR_METADATA_CORRUPTION, "relation \"%s\" not present in distribution \"%s\" it's attached to", relname, ds.Id)
	}
	check := true
	for _, entry := range rel.DistributionKey {
		if len(entry.Column) == 0 {
			if len(entry.Expr.ColRefs) == 0 {
				return fmt.Errorf("invalid routing expression for relation")
			} else {
				for _, cf := range entry.Expr.ColRefs {
					if _, ok = entries[cf.ColName]; !ok {
						check = false
						break
					}
				}
			}
		} else {
			if _, ok = entries[entry.Column]; !ok {
				check = false
				break
			}
		}
	}
	if check {
		return nil
	}

	return fmt.Errorf("create table stmt ignored: no matching distribution found")
}

func ProcessRangeNode(ctx context.Context, rm *rmeta.RoutingMetadataContext, routable bool, q *lyx.RangeVar) error {
	qualName := rfqn.RelationFQNFromRangeRangeVar(q)

	// CTE, skip
	if rm.RFQNIsCTE(qualName) {
		/* remember cte alias */
		rm.CTEAliases[q.Alias] = qualName.RelationName
		return nil
	}

	if ds, err := rm.GetRelationDistribution(ctx, qualName); err != nil {
		return err
	} else {
		rm.Rels[*qualName] = struct{}{}

		if ds.Id == distributions.REPLICATED {
			/* reference relations are tracked separately */
			rm.RefRels[*qualName] = struct{}{}
		} else if routable {
			rm.RoutableRels[*qualName] = struct{}{}
		}
	}

	rfqnNew := *rfqn.RelationFQNFromRangeRangeVar(q)

	if q.Alias != "" {
		/* remember table alias */
		rm.TableAliases[q.Alias] = rfqnNew
	} else {
		if rr, ok := rm.TableAliases[q.RelationName]; ok && rr.String() != rfqnNew.String() {
			return rerrors.NewComplexQueryError().Hint(fmt.Sprintf("relation aliasing ambiguity: %s vs %s", rfqnNew.String(), rr.String()))
		}
		rm.TableAliases[q.RelationName] = rfqnNew
	}
	return nil
}
