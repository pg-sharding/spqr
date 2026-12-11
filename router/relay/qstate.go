package relay

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/catalog"
	"github.com/pg-sharding/spqr/pkg/client"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/prepstatement"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/tupleslot"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/qparser"
	"github.com/pg-sharding/spqr/router/rerrors"
	"github.com/pg-sharding/spqr/router/statistics"
	"github.com/pg-sharding/spqr/router/twopc"
	"github.com/pg-sharding/spqr/router/xproto"
	spqrparser "github.com/pg-sharding/spqr/yacc/console"
)

func AdvancedPoolModeNeeded(rst RelayStateMgr) bool {
	return rst.Client().Rule().PoolMode == config.PoolModeTransaction && rst.Client().Rule().PoolPreparedStatement || config.RouterMode(config.RouterConfig().RouterMode) == config.ProxyMode
}

func ReplyVirtualParamState(cl client.Client, name string, val []byte) {
	/* TODO: handle errors */
	_ = cl.Send(
		&pgproto3.RowDescription{
			Fields: []pgproto3.FieldDescription{
				{
					Name:         []byte(name),
					DataTypeOID:  25,
					DataTypeSize: -1,
					TypeModifier: -1,
				},
			},
		},
	)

	_ = cl.Send(
		&pgproto3.DataRow{
			Values: [][]byte{
				[]byte(val),
			},
		},
	)
}

func ReplyVirtualParamStateTTS(cl client.Client, tts *tupleslot.TupleTableSlot) {
	/* TODO: handle errors */
	_ = cl.Send(
		&pgproto3.RowDescription{
			Fields: tts.Desc,
		},
	)

	for _, r := range tts.Raw {
		_ = cl.Send(
			&pgproto3.DataRow{
				Values: r,
			},
		)
	}
}

func newAbortedTxError() *spqrerror.SpqrError {
	return spqrerror.Newf(spqrerror.PG_ERRCODE_IN_FAILED_SQL_TRANSACTION, "current transaction is aborted, commands ignored until end of transaction block")
}

func (rst *RelayStateImpl) ProcQueryAdvancedTx(query string, binderQ func() error, doCaching bool) (*PortalDesc, error) {
	return rst.procQueryAdvancedTx(query, binderQ, doCaching, nil)
}

func (rst *RelayStateImpl) procPreparedQueryAdvancedTx(prepared *prepstatement.PreparedStatementDefinition, binderQ func() error, doCaching bool) (*PortalDesc, error) {
	return rst.procQueryAdvancedTx(prepared.Query, binderQ, doCaching, &prepared.Hints)
}

func (rst *RelayStateImpl) procQueryAdvancedTx(query string, binderQ func() error, doCaching bool, cachedHints *[]map[string]string) (*PortalDesc, error) {
	stmts, comments, err := rst.Parse(query, doCaching)
	if err != nil {
		if rst.QueryExecutor().TxStatus() == txstatus.TXACT {
			/* this way we format next msg correctly */
			rst.QueryExecutor().SetTxStatus(txstatus.TXERR)
		}
		spqrlog.Zero.Debug().Uint("client", rst.Client().ID()).Err(err).Msg("failed to parse query")
		if rst.QueryExecutor().TxStatus() == txstatus.TXERR {
			return nil, err
		}
		return nil, err
	}
	var hints []map[string]string
	if cachedHints != nil {
		hints = *cachedHints
	} else {
		hints = parseQueryHints(comments)
	}
	var pd *PortalDesc

	for i, stmt := range stmts {
		if i > 0 {
			if stmt == nil {
				continue
			}

			/* Okay, respond with CommandComplete first. */
			err = rst.QueryExecutor().SendCommandComplete()
			if err != nil {
				return nil, err
			}
		}

		rst.qp.SetStmt(stmt)

		txbefore := rst.QueryExecutor().TxStatus()
		if txbefore == txstatus.TXERR {

			/* If user supplied COMMIT in already-errored tx, simply rollback
			* and end tx block. */
			st, ok := stmt.(*lyx.TransactionStmt)
			if !ok {
				return nil, newAbortedTxError()
			}
			/* It is necessary here to change state to trigger correct
			* execution path ProcQueryAdvanced, that is, single-slice scatter-out
			* query (no 2pc commit management!) */
			if st.Kind == lyx.TRANS_STMT_COMMIT {
				st.Kind = lyx.TRANS_STMT_ROLLBACK
				/* We will actually send COMMIT as use command to shards, do not
				* override `query` */
			} else if st.Kind != lyx.TRANS_STMT_ROLLBACK {
				return nil, newAbortedTxError()
			}
		}

		startTime := time.Now()

		pd, err = rst.ProcQueryAdvanced(query, stmt, hints, binderQ, doCaching)

		spqrlog.SLogger.ReportStatement(spqrlog.StmtTypeQuery, query, time.Since(startTime))

		if txbefore != txstatus.TXIDLE && err != nil {
			rst.QueryExecutor().SetTxStatus(txstatus.TXERR)
		}

		/* outer function will complete relay here */
		if err != nil || rst.QueryExecutor().StatementFailed() {
			return nil, err
		}
	}

	return pd, err
}

func parseQueryHints(comments []string) []map[string]string {
	var hints []map[string]string
	for _, comment := range comments {
		if hint, err := qparser.ParseComment(comment); err == nil {
			hints = append(hints, hint)
		}
	}
	return hints
}

func (rst *RelayStateImpl) queryProc(hints []map[string]string, binderQ func() error) error {
	for _, hint := range hints {
		if err := rst.processSpqrHint(context.TODO(), hint, false, true); err != nil {
			return err
		}
	}

	return binderQ()
}

var (
	noDataPd = &PortalDesc{
		nodata: &pgproto3.NoData{},
	}
)

// ProcQueryAdvanced processes query, with router relay state
// There are several types of query that we want to process in non-passthrough way.
// For example, after BEGIN we wait until first client query witch can be router to some shard.
// So, we need to process SETs, BEGINs, ROLLBACKs etc ourselves.
// QueryStateExecutor provides set of function for either simple of extended protoc interactions
// query param is either plain query from simple proto or bind query from x proto
func (rst *RelayStateImpl) ProcQueryAdvanced(query string, stmt lyx.Node, hints []map[string]string, binderQ func() error, _ bool) (*PortalDesc, error) {

	/* !!! Do not complete relay here (no TX status management) !!! */

	spqrlog.Zero.Debug().Str("query", query).Str("txstatus", rst.qse.TxStatus().String()).Uint("client", rst.Client().ID()).Msg("process relay state advanced")

	statistics.IncTotalRequest()

	switch st := stmt.(type) {
	case nil:
		/* empty query */
		rst.QueryExecutor().ReplyEmptyQuery()
		// do not complete relay  here
		return noDataPd, nil
	case *lyx.TransactionStmt:

		switch st.Kind {
		case lyx.TRANS_STMT_BEGIN:
			err := rst.QueryExecutor().ExecBegin(query, st, false)
			return noDataPd, err

		case lyx.TRANS_STMT_COMMIT:
			for _, hint := range hints {
				if val, ok := hint[session.SPQR_COMMIT_STRATEGY]; ok {
					switch val {
					case twopc.CommitStrategy2pc:
						fallthrough
					case twopc.CommitStrategy1pc:
						fallthrough
					case twopc.CommitStrategyBestEffort:
						rst.Client().SetCommitStrategy(val)
					default:
						/*should error-out*/
					}
				}
			}

			if rst.QueryExecutor().TxStatus() != txstatus.TXACT && rst.QueryExecutor().TxStatus() != txstatus.TXERR {
				guc, err := rst.Client().FindBoolGUC(session.SPQR_AUTONOMOUS_TX)
				if err != nil {
					return nil, err
				}

				ok := guc.Get(rst.Client())
				if !ok {
					_ = rst.Client().ReplyWarningf(spqrerror.PG_NO_ACTIVE_SQL_TRANSACTION, "there is no transaction in progress")
				}
				rst.QueryExecutor().SetCommandCompleteTag("COMMIT")

				return noDataPd, nil
			}
			err := rst.QueryExecutor().ExecCommit(query)
			return noDataPd, err
		case lyx.TRANS_STMT_ROLLBACK:
			if rst.QueryExecutor().TxStatus() != txstatus.TXACT && rst.QueryExecutor().TxStatus() != txstatus.TXERR {
				guc, err := rst.Client().FindBoolGUC(session.SPQR_AUTONOMOUS_TX)
				if err != nil {
					return nil, err
				}

				ok := guc.Get(rst.Client())
				if !ok {
					_ = rst.Client().ReplyWarningf(spqrerror.PG_NO_ACTIVE_SQL_TRANSACTION, "there is no transaction in progress")
				}
				rst.QueryExecutor().SetCommandCompleteTag("ROLLBACK")
				return noDataPd, nil
			}
			err := rst.QueryExecutor().ExecRollback(query)
			return noDataPd, err

		default:
			return nil, fmt.Errorf("unknown transaction statement kind: %+v", st.Kind)
		}

	case *lyx.DiscardStmt:
		/* Close all prepared */

		for _, name := range rst.QueryExecutor().Client().ListPreparedStatements() {
			rst.QueryExecutor().Client().ClosePreparedStatement(name)
		}

		rst.QueryExecutor().SetCommandCompleteTag("DISCARD ALL")

		return noDataPd, nil
	case *lyx.DeallocateStmt:
		var cmdTag string
		if st.Name == "" {
			/* Close all */

			for _, name := range rst.QueryExecutor().Client().ListPreparedStatements() {
				rst.QueryExecutor().Client().ClosePreparedStatement(name)
			}
			cmdTag = "DEALLOCATE ALL"
		} else {
			rst.QueryExecutor().Client().ClosePreparedStatement(st.Name)
			cmdTag = "DEALLOCATE"
		}

		rst.QueryExecutor().SetCommandCompleteTag(cmdTag)

		return noDataPd, nil

	// with tx pooling we might have no active connection while processing set x to y
	case *lyx.VariableShowStmt:
		var pd *PortalDesc

		q, ok := stmt.(*lyx.VariableShowStmt)
		if !ok {
			return nil, rerrors.NewComplexQueryError()
		}

		// SHOW relations and SHOW reference_relations are admin
		// console commands, not PostgreSQL parameters: answer with
		// a hint instead of forwarding them to a shard. Only these
		// two are intercepted; other console SHOW targets such as
		// transaction_read_only are also real PostgreSQL parameters.
		switch strings.ToLower(q.Name) {
		case spqrparser.RelationsStr, spqrparser.ReferenceRelationsStr:
			return nil, spqrerror.Newf(spqrerror.PG_SYNTAX_ERROR,
				"SHOW %s is an SPQR admin console command", strings.ToLower(q.Name)).
				Hint("You are connected to an application database. In psql, run \\connect spqr-console and retry.")
		}

		param := virtualParamTransformName(q.Name)

		// manually create router response
		// here we just reply single row with single column value

		pd = &PortalDesc{
			rd: &pgproto3.RowDescription{
				Fields: []pgproto3.FieldDescription{
					{
						Name:         []byte(q.Name),
						DataTypeOID:  25,
						DataTypeSize: -1,
						TypeModifier: -1,
					},
				},
			},
		}

		if session.ParamIsBoolean(param) {

			guc, err := rst.Client().FindBoolGUC(param)
			if err != nil {
				return nil, err
			}

			val, err := guc.Show(rst.Client())
			if err != nil {
				return nil, err
			}

			tts := tupleslot.TupleTableSlot{
				Desc: []pgproto3.FieldDescription{
					{
						Name:         []byte(guc.ShortName()),
						DataTypeOID:  catalog.TEXTOID,
						DataTypeSize: -1,
						TypeModifier: -1,
					},
				},
			}

			tts.WriteDataRow(val)

			ReplyVirtualParamStateTTS(rst.Client(), &tts)

		} else if session.ParamIsString(param) {

			guc, err := rst.Client().FindStrGUC(param)
			if err != nil {
				return nil, err
			}

			val, err := guc.Show(rst.Client())
			if err != nil {
				return nil, err
			}

			tts := tupleslot.TupleTableSlot{
				Desc: []pgproto3.FieldDescription{
					{
						Name:         []byte(guc.ShortName()),
						DataTypeOID:  catalog.TEXTOID,
						DataTypeSize: -1,
						TypeModifier: -1,
					},
				},
			}

			tts.WriteDataRow(val)

			ReplyVirtualParamStateTTS(rst.Client(), &tts)

		} else {
			switch param {
			case session.SPQR_DISTRIBUTION:
				return nil, spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "parameter \"%s\" isn't user accessible",
					session.SPQR_DISTRIBUTION)

			case session.SPQR_ENGINE_V2:

				tts := tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("engine v2"),
							DataTypeOID:  catalog.TEXTOID,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				}

				if rst.Client().EnhancedMultiShardProcessing() {
					tts.WriteDataRow("on")
				} else {
					tts.WriteDataRow("off")
				}

				ReplyVirtualParamStateTTS(rst.Client(), &tts)

			case session.SPQR_COMMIT_STRATEGY:

				tts := tupleslot.TupleTableSlot{
					Desc: []pgproto3.FieldDescription{
						{
							Name:         []byte("commit strategy"),
							DataTypeOID:  25,
							DataTypeSize: -1,
							TypeModifier: -1,
						},
					},
				}
				tts.WriteDataRow(string(rst.Client().CommitStrategy()))

				ReplyVirtualParamStateTTS(rst.Client(), &tts)
			default:

				if strings.HasPrefix(param, "__spqr__") {
					ReplyVirtualParamState(rst.Client(), param, []byte(rst.Client().Params()[param]))
				} else {
					/* If router does dot have any info about param, fire query to random shard. */
					if _, ok := rst.Client().Params()[param]; !ok {
						err := rst.queryProc(hints, binderQ)
						return pd, err
					}

					ReplyVirtualParamState(rst.Client(), param, []byte(rst.Client().Params()[param]))
				}
			}
		}

		rst.QueryExecutor().SetCommandCompleteTag("SHOW")

		return pd, nil
	case *lyx.VariableSetStmt:

		q, ok := stmt.(*lyx.VariableSetStmt)
		if !ok {
			return nil, rerrors.NewComplexQueryError()
		}
		switch q.Kind {
		case lyx.VarTypeResetAll:
			rst.Client().ResetAll()

			rst.QueryExecutor().SetCommandCompleteTag("RESET")
		case lyx.VarTypeReset:
			switch q.Name {
			case "session_authorization", "role":

				if err := rst.QueryExecutor().ExecResetMetadata(rst, query, q.Name); err != nil {
					return nil, err
				}

				rst.Client().ResetParam(q.Name)
				if q.Name == "session_authorization" {
					rst.Client().ResetParam("role")
				}

				rst.QueryExecutor().SetCommandCompleteTag("RESET")
			default:

				param := virtualParamTransformName(q.Name)
				switch param {
				case session.SPQR_TARGET_SESSION_ATTRS:
					fallthrough
				case session.SPQR_TARGET_SESSION_ATTRS_ALIAS:
					rst.Client().ResetTsa()
				default:
					rst.Client().ResetParam(param)

					if err := rst.QueryExecutor().ExecReset(rst, query, param); err != nil {
						return nil, err
					}
				}

				rst.QueryExecutor().SetCommandCompleteTag("RESET")
			}
		/* TBD: support multi-set */
		// case pgquery.VariableSetKind_VAR_SET_MULTI:
		// 	qp.state = ParseStateSetLocalStmt{}
		// 	return qp.state, comment, nil
		case lyx.VarTypeSet, "":
			name := q.Name
			val := ""
			if len(q.Value) > 0 {
				val = q.Value[0]
			}

			/* Direct comparison with def tx ro is dummy, but we dont expect other such cases
			 */
			if strings.HasPrefix(name, "__spqr__") || name == session.PG_DEFAULT_TRANSACTION_READ_ONLY {
				ctx := context.TODO()
				if err := rst.processSpqrHint(ctx, map[string]string{
					name: val,
				}, q.IsLocal, false); err != nil {
					return nil, err
				}
			} else {
				if err := rst.QueryExecutor().ExecSet(rst, query, name, val, q.IsLocal); err != nil {
					return nil, err
				}
			}
		}

		return noDataPd, nil
	case *lyx.PrepareStmt:
		// sql level prepares stmt pooling
		if AdvancedPoolModeNeeded(rst) {
			spqrlog.Zero.Debug().Msg("sql level prep statement pooling support is on")

			// Extract the inner query using the token location recorded
			// by the parser: PrepareStmt.QueryLoc points right at the
			// first token of the query after the AS keyword.
			ss := query[st.QueryLoc:]

			if _, err := rst.relayParsePrepared(context.TODO(), st.Name, ss, nil); err != nil {
				return nil, err
			}

			rst.QueryExecutor().SetCommandCompleteTag("PREPARE")

			return nil, nil
		} else {
			// process like regular query
			err := rst.queryProc(hints, binderQ)
			return nil, err
		}
	case *lyx.ExecuteStmt:
		if AdvancedPoolModeNeeded(rst) {

			var params [][]byte
			var parameterFormatCodes []int16
			var resultFormatCodes []int16

			for _, p := range st.Params {
				switch q := p.(type) {
				case *lyx.AExprSConst:
					params = append(params, []byte(q.Value))
				case *lyx.AExprIConst:
					params = append(params, []byte(strconv.FormatInt(q.Value, 10)))
				case *lyx.AExprBConst:
					params = append(params, []byte(strconv.FormatBool(q.Value)))
				case *lyx.AExprNConst:
					/* NULL const */
					params = append(params, nil)
				default:
					return nil, rerrors.NewComplexQueryError()
				}
				parameterFormatCodes = append(parameterFormatCodes, xproto.FormatCodeText)
				resultFormatCodes = append(resultFormatCodes, xproto.FormatCodeText)
			}

			if err := rst.BindPrepared(context.TODO(),
				st.Name /* unnamed portal */, "",
				params,
				parameterFormatCodes,
				resultFormatCodes); err != nil {
				return nil, err
			}

			if err := rst.DescribePrepared(xproto.ObjectTypeStatement,
				st.Name,
				nil); err != nil {
				return nil, err
			}

			if err := rst.ExecutePortal( /* unnamed portal */ "", 0); err != nil {
				return nil, err
			}

			return nil, nil
		} else {
			// process like regular query
			err := rst.queryProc(hints, binderQ)
			return nil, err
		}
	default:
		err := rst.queryProc(hints, binderQ)
		return nil, err
	}
}

func (rst *RelayStateImpl) processSpqrHint(_ context.Context,
	mp map[string]string, isLocal bool, isStmt bool) error {
	for hintName := range mp {
		name := virtualParamTransformName(hintName)
		if strings.HasPrefix(name, "__spqr__") && !session.IsKnownSPQRHint(name) {
			if err := rst.Client().Send(&pgproto3.NoticeResponse{
				Severity: "WARNING",
				Code:     "01000",
				Message:  fmt.Sprintf("hint %q does not exist", hintName),
			}); err != nil {
				return err
			}
		}
	}

	lvl := session.VirtualParamLevelTxBlock

	if isStmt {
		lvl = session.VirtualParamLevelStatement
	}

	if isLocal {
		lvl = session.VirtualParamLevelLocal
	}

	for hintName, hintVal := range mp {
		name := virtualParamTransformName(hintName)
		if strings.HasPrefix(name, "__spqr__") && !session.IsKnownSPQRHint(name) {
			continue
		}
		value := strings.ToLower(hintVal)

		if session.ParamIsBoolean(name) {

			v, err := session.ParseBoolGUCValue(value)
			if err != nil {
				return err
			}
			guc, err := rst.Client().FindBoolGUC(name)
			if err != nil {
				return err
			}

			if err := guc.Set(rst.Client(), lvl, v); err != nil {
				return err
			}
		} else if session.ParamIsString(name) {

			guc, err := rst.Client().FindStrGUC(name)
			if err != nil {
				return err
			}

			if err := guc.Set(rst.Client(), lvl, hintVal); err != nil {
				return err
			}
		} else {

			switch name {
			case session.SPQR_DISTRIBUTION:
				rst.Client().SetDistribution(lvl, hintVal)
			/* We also accept pg default tx ro GUC as alias  */
			case session.PG_DEFAULT_TRANSACTION_READ_ONLY:
				switch value {
				case "true", "on", "ok":
					rst.Client().SetTsa(lvl, config.TargetSessionAttrsPR)
				case "false", "off", "no":
					rst.Client().SetTsa(lvl, config.TargetSessionAttrsRW)
				}
			case session.SPQR_ENGINE_V2:
				/* Ignore statement level here */
				switch value {
				case "true", "on", "ok":
					rst.Client().SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, true)
				case "false", "off", "no":
					rst.Client().SetEnhancedMultiShardProcessing(session.VirtualParamLevelTxBlock, false)
				}
			case session.SPQR_AUTO_DISTRIBUTION:

				if hintVal == distributions.REPLICATED {
					/* This is an ddl query, which creates relation along with attaching to REPLICATED distribution */
					rst.Client().SetAutoDistribution(hintVal)
					continue
				}

				_, err := rst.QueryRouter().Mgr().GetDistribution(context.TODO(), hintVal)
				if err != nil {
					return fmt.Errorf("SPQR invalid distribution '%s' for hint %s", hintVal, hintName)
				}

				/* Should we create distributed or reference relation? */

				_, ok := mp[session.SPQR_DISTRIBUTION_KEY]
				if !ok {
					guc, err := rst.Client().FindStrGUC(session.SPQR_DISTRIBUTION_KEY)
					if err != nil {
						return err
					}
					if guc.Get(rst.Client()) == "" {
						return fmt.Errorf("spqr distribution specified, but distribution key omitted")
					}
				}

				/* This is an ddl query, which creates relation along with attaching to distribution */
				rst.Client().SetAutoDistribution(hintVal)

				/*
				* this is too early to do anything with distribution hint, as we do not yet parsed
				* DDL of about-to-be-created relation
				 */

			case session.SPQR_COMMIT_STRATEGY:
				rst.Client().SetCommitStrategy(hintVal)
			default:
				rst.Client().SetParam(name, hintVal, isLocal)
			}
		}
	}

	rst.QueryExecutor().SetCommandCompleteTag("SET")

	return nil
}
