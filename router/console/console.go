package console

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/catalog"
	"github.com/pg-sharding/spqr/pkg/clientinteractor"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/models/sequences"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/pkg/workloadlog"
	rclient "github.com/pg-sharding/spqr/router/client"
	"github.com/pg-sharding/spqr/router/qlog"
	qlogprovider "github.com/pg-sharding/spqr/router/qlog/provider"
	"github.com/pg-sharding/spqr/router/rulerouter"
	spqrparser "github.com/pg-sharding/spqr/yacc/console"
)

const greeting = `
   ███████╗██████╗  ██████╗ ██████╗
   ██╔════╝██╔══██╗██╔═══██╗██╔══██╗
   ███████╗██████╔╝██║   ██║██████╔╝
   ╚════██║██╔═══╝ ██║▄▄ ██║██╔══██╗
   ███████║██║     ╚██████╔╝██║  ██║
   ╚══════╝╚═╝      ╚══▀▀═╝ ╚═╝  ╚═╝

   docs: https://pg-sharding.tech
`

type Console interface {
	Serve(ctx context.Context, rc rclient.RouterClient) error
	ProcessQuery(ctx context.Context, q string, sess *meta.ConsoleSession, rc rclient.RouterClient, gc catalog.GrantChecker) error
	Qlog() qlog.Qlog
	Mgr() meta.EntityMgr
}

type LocalInstanceConsole struct {
	entityMgr     meta.EntityMgr
	rrouter       rulerouter.RuleRouter
	qlogger       qlog.Qlog
	writer        workloadlog.WorkloadLog
	sequenceStats sequences.RouterSequenceStatsProvider

	displayGreeting bool

	stchan chan struct{}
}

var _ Console = &LocalInstanceConsole{}

func (l *LocalInstanceConsole) Mgr() meta.EntityMgr {
	return l.entityMgr
}

func NewLocalInstanceConsole(
	mgr meta.EntityMgr,
	rrouter rulerouter.RuleRouter,
	stchan chan struct{},
	writer workloadlog.WorkloadLog,
	sequenceStats sequences.RouterSequenceStatsProvider) (Console, error) {
	return &LocalInstanceConsole{
		entityMgr:       mgr,
		rrouter:         rrouter,
		qlogger:         qlogprovider.NewLocalQlog(),
		stchan:          stchan,
		writer:          writer,
		sequenceStats:   sequenceStats,
		displayGreeting: config.RouterConfig().DisplayGreeting,
	}, nil
}

func (l *LocalInstanceConsole) ExecuteMetadataQuery(
	ctx context.Context,
	tstmt spqrparser.Statement,
	sess *meta.ConsoleSession,
	rc rclient.RouterClient, gc catalog.GrantChecker) error {
	/* Should we proxy this request to coordinator? */

	mgr := l.entityMgr // sess.EffectiveMgr()

	var cf func()
	var err error

	cli := clientinteractor.NewPSQLInteractor(rc)
	switch tstmt := tstmt.(type) {
	case nil:
		/* ProcMetadataCommand can be called inside router's planned, so it
		* will normally reject nil statement. Handle this ourselves */
		return cli.ReplyEQR()
	case *spqrparser.Show:
		if err := gc.CheckGrants(catalog.RoleAdmin, rc.Rule()); err != nil {
			return err
		}
		switch tstmt.Kind {
		case spqrparser.SHOW_KIND_UNSPEC:
			switch tstmt.Cmd {
			case spqrparser.RoutersStr, spqrparser.TaskGroupStr, spqrparser.TaskGroupsStr,
				spqrparser.MoveTaskStr, spqrparser.MoveTasksStr, spqrparser.SequencesStr, spqrparser.MigrationsStr,
				spqrparser.RedistributeTasksStr, spqrparser.TaskGroupExtendedStr, spqrparser.TaskGroupsExtendedStr:
				mgr, cf, err = coord.DistributedMgr(ctx, l.entityMgr)
				if err != nil {
					return err
				}
				defer cf()
			}
		case spqrparser.SHOW_KIND_GLOBAL:
			mgr, cf, err = coord.DistributedMgr(ctx, l.entityMgr)
			if err != nil {
				return err
			}
			defer cf()
		} // else local
	case *spqrparser.Alter:
		distr := true
		switch el := tstmt.Element.(type) {
		case *spqrparser.System:
			if el.Rebootstrap || el.SetGUC != "" {
				distr = false
				break
			}
		}

		if err := gc.CheckGrants(catalog.RoleAdmin, rc.Rule()); err != nil {
			return err
		}
		if !distr {
			break
		}
		mgr, cf, err = coord.DistributedMgr(ctx, l.entityMgr)
		if err != nil {
			return err
		}
		defer cf()

	case *spqrparser.Begin:
		if err := gc.CheckGrants(catalog.RoleAdmin, rc.Rule()); err != nil {
			return err
		}
		mgr = l.entityMgr
	case *spqrparser.Commit:
		mgr, cf, err = coord.DistributedMgr(ctx, l.entityMgr)
		if err != nil {
			return err
		}
		defer cf()
		sess.SetMgr(mgr)
	default:
		if err := gc.CheckGrants(catalog.RoleAdmin, rc.Rule()); err != nil {
			return err
		}
		mgr, cf, err = coord.DistributedMgr(ctx, l.entityMgr)
		if err != nil {
			return err
		}
		defer cf()
	}

	// Execute all commands on local router
	// when inside a tx
	if !sess.IsInTx() {
		sess.SetMgr(mgr)
	}
	if stmt, ok := tstmt.(*spqrparser.Show); ok && stmt.Cmd == spqrparser.SequenceStatsStr {
		if err := gc.CheckGrants(catalog.RoleReader, rc.Rule()); err != nil {
			return cli.ReportError(err)
		}
		tts, err := meta.ProcessShowWithSequenceStats(ctx, stmt, mgr, nil, false, l.sequenceStats)
		if err != nil {
			return cli.ReportError(err)
		}
		return cli.ReplyTTS(tts)
	}

	tts, err := meta.ProcMetadataCommand(ctx, tstmt, sess, l.rrouter, rc.Rule(), l.writer, false, rc)
	if err != nil {
		return cli.ReportError(err)
	}
	return cli.ReplyTTS(tts)
}

// TODO : unit tests
func (l *LocalInstanceConsole) ProcessQuery(ctx context.Context, q string, sess *meta.ConsoleSession, rc rclient.RouterClient, gc catalog.GrantChecker) error {
	tstmt, err := spqrparser.Parse(q)
	if err != nil {
		spqrlog.Zero.Error().Str("query", q).Err(err).Msg("failed to parse query")
		return err
	}

	spqrlog.Zero.Trace().
		Str("query", q).
		Msg("processQueryInternal: parsed query")

	for _, stmt := range tstmt {
		if err := l.ExecuteMetadataQuery(ctx, stmt, sess, rc, gc); err != nil {
			return err
		}
	}
	return nil
}

// TODO : unit tests
func (l *LocalInstanceConsole) Serve(ctx context.Context, rc rclient.RouterClient) error {
	msgs := []pgproto3.BackendMessage{
		&pgproto3.AuthenticationOk{},
	}

	params := []string{"client_encoding", "standard_conforming_strings"}
	for _, p := range params {
		if v, ok := rc.Params()[p]; ok {
			msgs = append(msgs, &pgproto3.ParameterStatus{Name: p, Value: v})
		}
	}
	msgs = append(msgs, []pgproto3.BackendMessage{
		&pgproto3.ParameterStatus{Name: "integer_datetimes", Value: "on"},
		&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"},
		&pgproto3.ParameterStatus{Name: "DateStyle", Value: "ISO"},
		&pgproto3.ParameterStatus{Name: "server_version", Value: "console"},
		&pgproto3.ParameterStatus{Name: "default_transaction_read_only", Value: "off"},
		&pgproto3.ParameterStatus{Name: "in_hot_standby", Value: "off"},
		&pgproto3.BackendKeyData{ProcessID: rc.GetCancelPid(), SecretKey: rc.GetCancelKey()},
	}...)

	if l.displayGreeting {
		msgs = append(msgs,
			&pgproto3.NoticeResponse{
				Message: greeting,
			})
	}
	msgs = append(msgs,

		&pgproto3.ReadyForQuery{
			TxStatus: byte(txstatus.TXIDLE),
		},
	)

	for _, msg := range msgs {
		if err := rc.Send(msg); err != nil {
			spqrlog.Zero.Error().Err(err).Msg("")
			return err
		}
	}

	spqrlog.Zero.Debug().Msg("console.ProcClient start")

	mgr := l.entityMgr
	sess := meta.NewConsoleSession(mgr)

	prepared := map[string]string{}

	for {
		msg, err := rc.Receive()

		if err != nil {
			return err
		}

		switch v := msg.(type) {
		case *pgproto3.Query:
			if err := l.ProcessQuery(ctx, v.String, sess, rc, catalog.CurrentGrantChecker()); err != nil {
				_ = rc.ReplyErr(err)
				// continue to consume input
			}
		case *pgproto3.Parse:
			prepared[v.Name] = v.Query
			_ = rc.Send(&pgproto3.ParseComplete{})
		case *pgproto3.Bind:
			prepared[""] = prepared[v.PreparedStatement]
			_ = rc.Send(&pgproto3.BindComplete{})
		case *pgproto3.Describe:
			_ = rc.Send(&pgproto3.NoData{})
		case *pgproto3.Execute:
			switch q := prepared[""]; {
			case strings.Contains(q, "pg_isolation_test_session_is_blocked"):
				_ = replyImitatedRow(rc, "pg_isolation_test_session_is_blocked", "f")
			case strings.Contains(q, "set_config"):
				_ = replyImitatedRow(rc, "set_config", "on")
			default:
				_ = rc.ReplyErr(spqrerror.Newf(spqrerror.SPQR_UNEXPECTED,
					"extended protocol is not supported by the console"))
			}
		case *pgproto3.Sync:
			_ = rc.Send(&pgproto3.ReadyForQuery{TxStatus: byte(txstatus.TXIDLE)})
		case *pgproto3.Flush:
			_ = rc.Flush()
		case *pgproto3.Close:
			_ = rc.Send(&pgproto3.CloseComplete{})
		case *pgproto3.Terminate:
			return nil
		default:
			_ = rc.ReplyErr(spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "unexpected postgresql proto message with type: %T", v))

			spqrlog.Zero.Info().
				Type("message type", v).
				Msg("unexpected postgresql proto message with type")
		}
	}
}

func replyImitatedRow(rc rclient.RouterClient, header, value string) error {
	cli := clientinteractor.NewPSQLInteractor(rc)
	if err := cli.WriteHeader(header); err != nil {
		return err
	}
	if err := cli.WriteDataRow(value); err != nil {
		return err
	}
	return rc.Send(&pgproto3.CommandComplete{CommandTag: fmt.Appendf(nil, "SELECT 1")})
}
func (l *LocalInstanceConsole) Qlog() qlog.Qlog {
	return l.qlogger
}
