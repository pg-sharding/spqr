package frontend

import (
	"context"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/pkg/workloadlog"
	"github.com/pg-sharding/spqr/router/client"
	"github.com/pg-sharding/spqr/router/poolmgr"
	"github.com/pg-sharding/spqr/router/qrouter"
	"github.com/pg-sharding/spqr/router/relay"
	"github.com/pg-sharding/spqr/router/statistics"
	"github.com/pg-sharding/spqr/router/xproto"
)

func teardownPipeline(rst relay.RelayStateMgr, err error) error {

	defer rst.QueryExecutor().FinishBlock()

	if err == nil {

		if err := rst.CompleteRelay(); err != nil {
			if err := rst.CompleteRelayClient(); err != nil {

				/* XXXX: terminate? */
				return err
			}
			return err
		}

		return rst.CompleteRelayClient()
	}

	if err := rst.Cleanup(); err != nil {
		return err
	}

	switch err {
	case io.ErrUnexpectedEOF:
		fallthrough
	case io.EOF:
		return err
		// ok
	default:
		if spqrErr, ok := err.(*spqrerror.SpqrError); ok {
			ev := spqrlog.ForClient(rst.Client()).Error().Err(err).
				Uint("client", rst.Client().ID()).
				Str("tx-status", rst.QueryExecutor().TxStatus().String())

			if spqrErr.InternalQuery != "" {
				ev = ev.Str("QUERY", spqrErr.InternalQuery)
			}
			if spqrErr.ErrorCode != "" {
				ev = ev.Str("SQLSTATE", spqrErr.ErrorCode)
			}
			if spqrErr.ErrContext != "" {
				ev = ev.Str("CONTEXT", spqrErr.ErrContext)
			}
			if spqrErr.ErrDetail != "" {
				ev = ev.Str("DETAIL", spqrErr.ErrDetail)
			}
			if spqrErr.ErrHint != "" {
				ev = ev.Str("HINT", spqrErr.ErrHint)
			}

			ev.Msg("client iteration done with error")
		} else {
			spqrlog.ForClient(rst.Client()).Error().
				Err(err).
				Uint("client", rst.Client().ID()).
				Str("tx-status", rst.QueryExecutor().TxStatus().String()).
				Msg("client iteration done with error")
		}

		/* try to report error to user  */
		if rst.QueryExecutor().TxStatus() == txstatus.TXERR {
			if rerr := rst.Client().ReplyErrWithTxStatus(err, txstatus.TXERR); rerr != nil {
				return rerr
			}
		} else {
			if rerr := rst.ResetWithError(err); rerr != nil {
				return rerr
			}
		}

		return err
	}
}

func ReplyErrUtil(rst relay.RelayStateMgr, err error) error {
	switch err {
	case nil:
		/* ok */

		return nil
	case io.ErrUnexpectedEOF:
		fallthrough
	case io.EOF:
		return err
		// ok
	default:

		if spqrErr, ok := err.(*spqrerror.SpqrError); ok {
			ev := spqrlog.ForClient(rst.Client()).Error().Err(err).
				Uint("client", rst.Client().ID()).
				Str("tx-status", rst.QueryExecutor().TxStatus().String())

			if spqrErr.InternalQuery != "" {
				ev = ev.Str("QUERY", spqrErr.InternalQuery)
			}
			if spqrErr.ErrorCode != "" {
				ev = ev.Str("SQLSTATE", spqrErr.ErrorCode)
			}
			if spqrErr.ErrContext != "" {
				ev = ev.Str("CONTEXT", spqrErr.ErrContext)
			}
			if spqrErr.ErrDetail != "" {
				ev = ev.Str("DETAIL", spqrErr.ErrDetail)
			}
			if spqrErr.ErrHint != "" {
				ev = ev.Str("HINT", spqrErr.ErrHint)
			}

			ev.Msg("client iteration done with error")
		} else {

			spqrlog.ForClient(rst.Client()).Error().Err(err).
				Uint("client", rst.Client().ID()).Str("tx-status", rst.QueryExecutor().TxStatus().String()).
				Msg("client iteration done with error")
		}

		/* try to report error to user  */
		if rerr := rst.Reset(); rerr != nil {
			return rerr
		}

		return rst.Client().ReplyErrMsgPure(err)
	}
}

// ProcessMessage: process client iteration, until next transaction status idle
func ProcessMessage(rst relay.RelayStateMgr, msg pgproto3.FrontendMessage) error {
	if rst.WaitingForSync() {
		switch msg.(type) {
		case *pgproto3.Sync, *pgproto3.Flush, *pgproto3.Terminate:
		default:
			return nil
		}
	}

	rst.QueryExecutor().StartBlock()

	switch q := msg.(type) {
	case *pgproto3.Terminate:
		return nil
	case *pgproto3.Flush:
		spqrlog.ForClient(rst.Client()).Debug().
			Uint("client", rst.Client().ID()).
			Msg("client connection flushed")

		if err := ReplyErrUtil(rst, nil); err != nil {
			return err
		}

		return rst.Client().Flush()
	case *pgproto3.Sync:

		/* XXX: dont do it in flush case */
		rst.PipelineCleanup()

		spqrlog.ForClient(rst.Client()).Debug().
			Uint("client", rst.Client().ID()).
			Str("txstatus", rst.QueryExecutor().TxStatus().String()).
			Msg("client connection synced")

		return teardownPipeline(rst, nil)
	case *pgproto3.Close:

		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))
	case *pgproto3.Query:
		// A simple Query closes the unnamed portal even inside a transaction.
		rst.CloseUnnamedPortal()

		tm := time.Now()

		if rst.QueryExecutor().TxStatus() == txstatus.TXIDLE {
			/* XXX: support implicit tx semantics here */
			statistics.RecordStartTime(statistics.StatisticsTypeRouter, tm, rst.Client())
		}

		_, err := rst.ProcQueryAdvancedTx(q.String, func() error {
			return rst.ProcessSimpleQuery(q, true)
		}, false)

		if err == nil {
			/* Okay, respond with CommandComplete first. */
			err = rst.QueryExecutor().SendCommandComplete()
		} else {
			if sErr, ok := err.(*spqrerror.SpqrError); ok {
				/* For simple query, set explicit query string in error message */
				err = sErr.Query(q.String)
			}
		}

		rst.Client().ClosePreparedStatement("")

		if config.RouterConfig().LogQuery {
			spqrlog.ForClient(rst.Client()).Info().
				Uint("client", rst.Client().ID()).Str("query", q.String).TimeDiff("time", time.Now(), tm).Msg("executed query")
		} else {
			spqrlog.ForClient(rst.Client()).Info().
				Uint("client", rst.Client().ID()).TimeDiff("time", time.Now(), tm).Msg("executed query")
		}

		return teardownPipeline(rst, err)
	/* These messages do not trigger immediate processing */
	case *pgproto3.Parse:
		// copy interface
		cpQ := *q
		cpQ.Query = strings.Clone(q.Query)
		cpQ.ParameterOIDs = slices.Clone(q.ParameterOIDs)

		q = &cpQ

		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))
	case *pgproto3.Describe:
		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))
	case *pgproto3.FunctionCall:
		// copy interface
		cpQ := *q
		q = &cpQ
		q.Arguments = xproto.CopyByteSlices(q.Arguments)

		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))
	case *pgproto3.Execute:
		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))
	case *pgproto3.Bind:
		// copy interface
		cpQ := *q
		q = &cpQ
		q.Parameters = xproto.CopyByteSlices(q.Parameters)
		q.ResultFormatCodes = slices.Clone(q.ResultFormatCodes)
		q.ParameterFormatCodes = slices.Clone(q.ParameterFormatCodes)

		/* Flush pending, if any */
		return ReplyErrUtil(rst, rst.ProcessOneMsgCarefully(context.Background(), q))

	default:
		return nil
	}
}

func Frontend(qr qrouter.QueryRouter, cl client.RouterClient, cmngr poolmgr.PoolMgr, writer workloadlog.WorkloadLog) error {
	if pc, ok := cl.(*client.PsqlClient); ok {
		unregister := pc.RegisterClientLog(cl.ID())
		defer unregister()
	}

	spqrlog.ForClient(cl).Info().
		Uint("client", cl.ID()).
		Str("user", cl.Usr()).
		Str("db", cl.DB()).
		Msg("process frontend for route")

	if config.RouterConfig().PgprotoDebug {
		_ = cl.ReplyDebugNoticef("process frontend for route %s %s", cl.Usr(), cl.DB())
	}
	rst := relay.NewRelayState(qr, cl, cmngr)

	defer func() {
		spqrlog.ForClient(cl).Debug().Uint("client", cl.ID()).Msg("closing relay")
		if err := rst.Close(); err != nil {
			spqrlog.ForClient(cl).Debug().Uint("client", cl.ID()).Err(err).Msg("failed to close relay state")
		}
	}()

	var msg pgproto3.FrontendMessage
	var err error

	for {
		msg, err = cl.Receive()
		if err != nil {
			switch err {
			case io.ErrUnexpectedEOF:
				fallthrough
			case io.EOF:
				// EOF is OK.
				return nil
			default:
				return rst.ResetWithError(err)
			}
		}

		if writer != nil && writer.IsLogging() {
			switch writer.GetMode() {
			case workloadlog.All:
				writer.RecordWorkload(msg, cl.ID())
			case workloadlog.Client:
				if writer.ClientMatches(cl.ID()) {
					writer.RecordWorkload(msg, cl.ID())
				}
			}
		}

		err := ProcessMessage(rst, msg)

		switch err {
		case io.ErrUnexpectedEOF:
			// disconnect
			fallthrough
		case io.EOF:
			return nil
		}
	}
}
