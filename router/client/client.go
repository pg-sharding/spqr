package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/caio/go-tdigest"
	"github.com/pg-sharding/spqr/pkg/errcounter"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/prepstatement"
	"github.com/spaolacci/murmur3"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/auth"
	"github.com/pg-sharding/spqr/pkg/client"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/conn"
	"github.com/pg-sharding/spqr/pkg/pool"
	routerproto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/port"
	"github.com/pg-sharding/spqr/router/route"
	"github.com/pg-sharding/spqr/router/server"
	"github.com/pg-sharding/spqr/router/statistics"
	"github.com/pg-sharding/spqr/router/twopc"
)

type RouterClient interface {
	client.Client
	prepstatement.PreparedStatementMapper

	session.SessionParamsHolder
	Server() server.Server
	/* functions for operation with client's server */

	Unroute() error

	Auth(rt *route.Route) error

	AssignRule(rule *config.FrontendRule) error
	AssignServerConn(srv server.Server) error
	SwitchServerConn(srv server.Server) error

	AssignRoute(r *route.Route) error

	Route() *route.Route
	Rule() *config.FrontendRule

	/* Client target-session-attrs policy */

	ResetTsa()

	/* Client state relation to connection allocation logic, e.g.
	* requested target-session-attrs and such */
	AllocParams() pool.ConnAllocParams

	ReplyParseComplete() error
	ReplyBindComplete() error
	ReplyCloseComplete() error

	GetCancelPid() uint32
	GetCancelKey() []byte
}

type PsqlClient struct {
	session.SessionParamsHolder
	/* cancel */
	csm *pgproto3.CancelRequest

	peekMsg pgproto3.FrontendMessage

	cancelPid uint32
	cancelKey []byte

	ReplyClientId bool

	rule *config.FrontendRule

	/* If any reason to access tcp iface... */

	tcpconn net.Conn

	conn conn.RawConn

	r *route.Route

	prepStmts     map[string]*prepstatement.PreparedStatementDefinition
	prepStmtsHash map[string]uint64

	be *pgproto3.Backend

	incoming       chan pgproto3.FrontendMessage
	incomingCtx    context.Context
	incomingCancel context.CancelFunc
	incomingErr    atomic.Pointer[readAheadError]

	startupMsg *pgproto3.StartupMessage
	id         uint

	cacheCC pgproto3.CommandComplete

	RouterTime *tdigest.TDigest
	ShardTime  *tdigest.TDigest

	TimeData *statistics.StartTimes

	ec errcounter.ErrCounter

	icpChan chan struct{}

	serverP atomic.Pointer[server.Server]
}

var _ RouterClient = &PsqlClient{}

type readAheadError struct {
	err error
}

// Wait implements [RouterClient].
func (cl *PsqlClient) Wait() {
	spqrlog.Zero.Debug().Uint("id", cl.ID()).Msg("waiting with client")
	<-cl.icpChan
}

// Wake implements [RouterClient].
func (cl *PsqlClient) Wake() {
	spqrlog.Zero.Debug().Uint("id", cl.ID()).Msg("waking up client")
	cl.icpChan <- struct{}{}
}

// Add implements statistics.StatHolder.
func (cl *PsqlClient) Add(st statistics.StatisticsType, value float64) error {
	switch st {
	case statistics.StatisticsTypeRouter:
		return cl.RouterTime.Add(value)
	case statistics.StatisticsTypeShard:
		return cl.ShardTime.Add(value)
	default:
		// panic?
		return nil
	}
}

func (cl *PsqlClient) SetErrCounter(ec errcounter.ErrCounter) {
	cl.ec = ec
}

// Conn implements RouterClient.
func (cl *PsqlClient) Conn() net.Conn {
	return cl.tcpconn
}

// GetTimeData implements statistics.StatHolder.
func (cl *PsqlClient) GetTimeData() *statistics.StartTimes {
	return cl.TimeData
}

// GetTimeQuantile implements statistics.StatHolder.
func (cl *PsqlClient) GetTimeQuantile(statType statistics.StatisticsType, q float64) float64 {

	switch statType {
	case statistics.StatisticsTypeRouter:
		if cl.RouterTime.Count() == 0 {
			return 0
		}

		return cl.RouterTime.Quantile(q)
	case statistics.StatisticsTypeShard:
		if cl.ShardTime.Count() == 0 {
			return 0
		}

		return cl.ShardTime.Quantile(q)
	default:
		return 0
	}
}

// RecordStartTime implements statistics.StatHolder.
func (cl *PsqlClient) RecordStartTime(statType statistics.StatisticsType, t time.Time) {
	if cl.TimeData == nil {
		cl.TimeData = &statistics.StartTimes{}
	}

	switch statType {
	case statistics.StatisticsTypeRouter:
		cl.TimeData.RouterStart = t
	case statistics.StatisticsTypeShard:
		cl.TimeData.ShardStart = t
	}
}

func NewPsqlClient(pgconn conn.RawConn, pt port.RouterPortType, showNoticeMessages bool, instanceDefaultTsa string) RouterClient {
	var targetSessionAttrs string
	if instanceDefaultTsa != "" {
		targetSessionAttrs = instanceDefaultTsa
	} else {
		targetSessionAttrs = config.TargetSessionAttrsRW
	}

	// enforce default port behaviour
	if pt == port.RORouterPortType {
		targetSessionAttrs = config.TargetSessionAttrsPS
	}

	defaultCommitStrategy := config.RouterConfig().DefaultCommitStrategy
	if defaultCommitStrategy == "" {
		defaultCommitStrategy = twopc.CommitStrategyBestEffort
	}

	sh := session.NewSimpleHandler(targetSessionAttrs, showNoticeMessages, defaultCommitStrategy)

	cl := &PsqlClient{
		SessionParamsHolder: sh,
		conn:                pgconn,
		tcpconn:             pgconn,
		startupMsg:          &pgproto3.StartupMessage{},
		prepStmts:           map[string]*prepstatement.PreparedStatementDefinition{},
		prepStmtsHash:       map[string]uint64{},

		icpChan: make(chan struct{}),

		serverP: atomic.Pointer[server.Server]{},
	}

	cl.id = spqrlog.GetPointer(cl)

	cl.serverP.Store(nil)

	cl.RouterTime, _ = tdigest.New()
	cl.ShardTime, _ = tdigest.New()

	return cl
}

func (cl *PsqlClient) GetCancelPid() uint32 {
	return cl.cancelPid
}

func (cl *PsqlClient) GetCancelKey() []byte {
	return cl.cancelKey
}

func (cl *PsqlClient) SetAuthType(t uint32) error {
	return cl.be.SetAuthType(t)
}

func (cl *PsqlClient) ConstructClientParams() *pgproto3.Query {
	query := &pgproto3.Query{
		String: "RESET ALL;",
	}

	for k, v := range cl.Params() {
		if k == "user" {
			continue
		}
		if k == "database" {
			continue
		}
		if k == "options" {
			continue
		}
		if k == "password" {
			continue
		}

		if len(k) >= 6 && k[0:6] == "__spqr" {
			continue
		}

		query.String += fmt.Sprintf("SET %s='%s';", k, v)
	}

	return query
}

func (cl *PsqlClient) StorePreparedStatement(d *prepstatement.PreparedStatementDefinition) {

	hData := make([]byte, len(d.Query)+4*len(d.ParameterOIDs))

	copy(hData, d.Query)

	off := len(d.Query)
	for _, n := range d.ParameterOIDs {
		binary.BigEndian.PutUint32(hData[off:off+4], n)
		off += 4
	}

	hash := murmur3.Sum64(hData)
	cl.prepStmts[d.Name] = d
	cl.prepStmtsHash[d.Name] = hash
}

func (cl *PsqlClient) ClosePreparedStatement(name string) {
	delete(cl.prepStmts, name)
	delete(cl.prepStmtsHash, name)
}

func (cl *PsqlClient) ListPreparedStatements() []string {
	var ret []string

	for k := range cl.prepStmts {
		ret = append(ret, k)
	}

	return ret
}

func (cl *PsqlClient) PreparedStatementQueryByName(name string) string {
	if v, ok := cl.prepStmts[name]; ok {
		return v.Query
	}
	return ""
}

func (cl *PsqlClient) PreparedStatementDefinitionByName(name string) *prepstatement.PreparedStatementDefinition {
	if v, ok := cl.prepStmts[name]; ok {
		return v
	}
	return nil
}

func (cl *PsqlClient) PreparedStatementQueryHashByName(name string) uint64 {
	return cl.prepStmtsHash[name]
}

func (cl *PsqlClient) Reply(msg string) error {
	cl.cacheCC.CommandTag = []byte("SELECT 1")
	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
			{
				Name:                 []byte("psql client"),
				TableOID:             0,
				TableAttributeNumber: 0,
				DataTypeOID:          25,
				DataTypeSize:         -1,
				TypeModifier:         -1,
				Format:               0,
			},
		}},
		&pgproto3.DataRow{Values: [][]byte{[]byte(msg)}},
		&cl.cacheCC,
		&pgproto3.ReadyForQuery{},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	return nil
}

var (
	bindCMsg  = &pgproto3.BindComplete{}
	closeCMsg = &pgproto3.CloseComplete{}
	parseCMsg = &pgproto3.ParseComplete{}
)

func (cl *PsqlClient) ReplyParseComplete() error {
	return cl.Send(parseCMsg)
}

func (cl *PsqlClient) ReplyBindComplete() error {
	return cl.Send(bindCMsg)
}

func (cl *PsqlClient) ReplyCloseComplete() error {
	return cl.Send(closeCMsg)
}

func (cl *PsqlClient) Reset() error {
	serv := cl.serverP.Load()
	cl.serverP.Store(nil)

	if serv == nil || *serv == nil {
		return nil
	}
	return (*serv).Reset()
}

func (cl *PsqlClient) ReplyNotice(message string) error {
	return cl.Send(&pgproto3.NoticeResponse{
		Message: "NOTICE: " + message,
	})
}

func (cl *PsqlClient) ReplyDebugNotice(msg string) error {
	if v, ok := cl.Params()["client_min_messages"]; !ok {
		return nil
	} else {
		if v != "notice" {
			return nil
		}
	}

	return cl.Send(&pgproto3.NoticeResponse{
		Message: "ROUTER NOTICE: " + msg,
	})
}

func (cl *PsqlClient) ReplyDebugNoticef(fmtString string, args ...any) error {
	return cl.ReplyDebugNotice(fmt.Sprintf(fmtString, args...))
}

func (cl *PsqlClient) ReplyWarningMsg(code string, errmsg string) error {
	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.NoticeResponse{
			Message:  errmsg,
			Severity: "WARNING",
			Detail:   fmt.Sprintf("client id %d", cl.ID()),
			Code:     code,
		},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	return nil
}

func (cl *PsqlClient) ReplyWarningf(code string, fmtString string, args ...any) error {
	return cl.ReplyWarningMsg(code, fmt.Sprintf(fmtString, args...))
}

func (cl *PsqlClient) ID() uint {
	return cl.id
}

// AllocParams implements [RouterClient].
func (cl *PsqlClient) AllocParams() pool.ConnAllocParams {
	params := pool.ConnAllocParams{
		Clid:    cl.ID(),
		Tsa:     cl.GetTsa(),
		Context: cl.incomingCtx,
	}

	if guc, err := cl.FindStrGUC(session.SPQR_EXECUTE_ON); err == nil &&
		guc.Get(cl) != "" {
		if hfGuc, err := cl.FindStrGUC(session.SPQR_EXECUTE_HOST_FILTER); err == nil {
			params.HostFilter = hfGuc.Get(cl)
		}
	}

	return params
}

func (cl *PsqlClient) Shards() []shard.ShardHostInstance {

	serv := cl.serverP.Load()

	if serv == nil || *serv == nil {
		return nil
	}

	return (*serv).Datashards()
}

func (cl *PsqlClient) Rule() *config.FrontendRule {
	return cl.rule
}

/* this is for un-protected access for client's server variable, in cases when
concurrent Unroute() is impossible */

func (cl *PsqlClient) Server() server.Server {
	serv := cl.serverP.Load()
	if serv == nil {
		return nil
	}
	return *serv
}

/* This method can be called concurrently with Cancel() */
func (cl *PsqlClient) Unroute() error {
	serv := cl.serverP.Load()

	if serv == nil || *serv == nil {
		/* TBD: raise error here sometimes? */
		return nil
	}

	cl.serverP.Store(nil)
	return nil
}

/* This method can be called concurrently with Unroute() */
func (cl *PsqlClient) Cancel() error {
	serv := cl.serverP.Load()

	if serv == nil || *serv == nil {
		/* TBD: raise error here sometimes? */
		return nil
	}

	/* server is locked,  */
	return (*serv).Cancel()
}

/* This method can be called concurrently with Unroute() */
func (cl *PsqlClient) CancellableIDs() []uint32 {
	serv := cl.serverP.Load()

	if serv == nil || *serv == nil {
		/* TBD: raise error here sometimes? */
		return nil
	}

	return (*serv).CancellableIDs()
}

func (cl *PsqlClient) AssignRule(rule *config.FrontendRule) error {
	if cl.rule != nil {
		return fmt.Errorf("client has active rule %s:%s", rule.Usr, rule.DB)
	}
	cl.rule = rule

	return nil
}

const pingRoute = "spqr-ping"

// startup + ssl/cancel
func (cl *PsqlClient) Init(tlsconfig *tls.Config) error {
	for {
		var backend *pgproto3.Backend

		var sm *pgproto3.StartupMessage

		headerRaw := make([]byte, 4)

		_, err := cl.conn.Read(headerRaw)
		if err != nil {
			return err
		}

		msgSize := int(binary.BigEndian.Uint32(headerRaw))

		if msgSize < 8 {
			return fmt.Errorf("message has unexpected size %d", msgSize)
		}
		msgSize -= 4

		msg := make([]byte, msgSize)
		_, err = cl.conn.Read(msg)
		if err != nil {
			return err
		}

		protoVer := binary.BigEndian.Uint32(msg)

		spqrlog.Zero.Debug().
			Uint("client", cl.ID()).
			Uint32("proto-version", protoVer).
			Int64("ms", time.Now().UnixMilli()).
			Msg("received protocol version")

		switch protoVer {
		case conn.GSSREQ:
			spqrlog.Zero.Debug().Uint("client", cl.ID()).Msg("negotiate gss enc request")
			_, err := cl.conn.Write([]byte{'N'})
			if err != nil {
				return err
			}
			// proceed next iter, for protocol version number or GSSAPI interaction
			continue

		case conn.SSLREQ:
			if tlsconfig == nil {
				_, err := cl.conn.Write([]byte{'N'})
				if err != nil {
					return err
				}
				// proceed next iter, for protocol version number or GSSAPI interaction
				continue
			}

			_, err := cl.conn.Write([]byte{'S'})
			if err != nil {
				return err
			}

			cl.conn = tls.Server(cl.conn, tlsconfig)

			backend = pgproto3.NewBackend(bufio.NewReader(cl.conn), cl.conn)

			frsm, err := backend.ReceiveStartupMessage()
			if err != nil {
				return fmt.Errorf("failed to receive continuation startup message: %w", err)
			}

			spqrlog.Zero.Debug().
				Uint("client", cl.ID()).
				Uint32("proto-version", protoVer).
				Msg("completed TLS setup")

			switch msg := frsm.(type) {
			case *pgproto3.StartupMessage:
				sm = msg
			default:
				return fmt.Errorf("received unexpected message type %T", frsm)
			}

		case conn.CANCELREQ:
			cl.csm = &pgproto3.CancelRequest{}
			if err = cl.csm.Decode(msg); err != nil {
				return err
			}

			return nil
		default:
			if protoVer>>16 == 3 {

				// reuse
				sm = &pgproto3.StartupMessage{}
				binary.BigEndian.PutUint32(msg, pgproto3.ProtocolVersion30)
				err = sm.Decode(msg)

				if err != nil {
					spqrlog.Zero.Error().Err(err).Msg("error while decoding startup message")

					errM := &pgproto3.ErrorResponse{
						Severity: "FATAL",
						Message:  err.Error(),
					}

					errB, errEnc := errM.Encode(nil)
					if errEnc != nil {
						/* Shouldnt happen anyway */
						return err
					}

					_, _ = cl.conn.Write(errB)
					return err
				}
				backend = pgproto3.NewBackend(bufio.NewReader(cl.conn), cl.conn)

				if protoVer&0xFFFF != 0 {

					m := pgproto3.NegotiateProtocolVersion{
						NewestMinorProtocol: pgproto3.ProtocolVersionNumber,
					}

					for opname := range sm.Parameters {
						if strings.HasPrefix(opname, "_pq_.") {
							m.UnrecognizedOptions = append(m.UnrecognizedOptions, opname)
						}
					}

					buf, err := m.Encode(nil)
					if err != nil {
						return err
					}
					_, err = cl.conn.Write(buf)
					if err != nil {
						return err
					}
				}
			} else {
				return fmt.Errorf("protocol number %d not supported", protoVer)
			}
		}

		/* setup client params */

		for k, v := range sm.Parameters {
			cl.SetParam(k, v, false)
		}

		cl.startupMsg = sm
		cl.be = backend

		key := rand.Uint32()
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, key)
		cl.cancelKey = buf
		cl.cancelPid = uint32(rand.Int31())

		spqrlog.Zero.Debug().
			Uint("client", cl.ID()).
			Bytes("cancelKey", cl.cancelKey).
			Uint32("cancelPid", cl.cancelPid)

		if cl.DB() == pingRoute && cl.Usr() == pingRoute {
			return nil
		}

		cl.SetUsr(cl.Usr())
		cl.SetStartupParams(sm.Parameters)

		if tlsconfig != nil && protoVer != conn.SSLREQ {
			if err := cl.Send(
				&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Message:  "SSL IS REQUIRED",
				}); err != nil {
				return err
			}
		}

		return nil
	}
}

func (cl *PsqlClient) Auth(rt *route.Route) error {
	spqrlog.Zero.Info().
		Uint("client", cl.ID()).
		Str("user", cl.Usr()).
		Str("db", cl.DB()).
		Msg("processing frontend auth")

	if err := auth.AuthFrontend(cl, cl.Rule()); err != nil {
		for _, msg := range []pgproto3.BackendMessage{
			&pgproto3.ErrorResponse{
				Severity: "ERROR",
				Message:  fmt.Sprintf("auth failed %s", err),
			},
		} {
			if err := cl.Send(msg); err != nil {
				return err
			}
		}
		return err
	}

	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.AuthenticationOk{},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	spqrlog.Zero.Info().
		Uint("client", cl.ID()).
		Str("user", cl.Usr()).
		Str("db", cl.DB()).
		Msg("client connection for rule accepted")

	/* XXX: generate defaults for virtual pool too */
	if cl.Rule().PoolMode != config.PoolModeVirtual {
		ps, err := rt.Params()
		if err != nil {
			spqrlog.Zero.Error().Err(err).Msg("")
			return err
		}
		for key, msg := range ps {
			if err := cl.Send(&pgproto3.ParameterStatus{
				Name:  key,
				Value: msg,
			}); err != nil {
				return err
			}
		}
	}

	if err := cl.Send(&pgproto3.BackendKeyData{
		ProcessID: cl.cancelPid,
		SecretKey: cl.cancelKey,
	}); err != nil {
		return err
	}

	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.ReadyForQuery{
			TxStatus: byte(txstatus.TXIDLE),
		},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	return nil
}

func (cl *PsqlClient) StartupMessage() *pgproto3.StartupMessage {
	return cl.startupMsg
}

const DefaultUsr = "default"
const DefaultDB = "default"
const DefaultDS = "default"

func (cl *PsqlClient) Usr() string {
	if usr, ok := cl.startupMsg.Parameters["user"]; ok {
		return usr
	}
	return DefaultUsr
}

func (cl *PsqlClient) DB() string {
	if db, ok := cl.startupMsg.Parameters["database"]; ok {
		return db
	}

	return DefaultDB
}

func (cl *PsqlClient) receivePassword() (string, error) {
	msg, err := cl.be.Receive()
	if err != nil {
		return "", err
	}

	switch v := msg.(type) {
	case *pgproto3.PasswordMessage:
		return v.Password, nil
	default:
		return "", fmt.Errorf("failed to receive password from backend msg")
	}
}

func (cl *PsqlClient) PasswordCT() (string, error) {
	if db, ok := cl.startupMsg.Parameters["password"]; ok {
		return db, nil
	}

	if err := cl.Send(&pgproto3.AuthenticationCleartextPassword{}); err != nil {
		return "", err
	}

	return cl.receivePassword()
}

func (cl *PsqlClient) PasswordMD5(salt [4]byte) (string, error) {
	if err := cl.Send(&pgproto3.AuthenticationMD5Password{
		Salt: salt,
	}); err != nil {
		return "", err
	}
	return cl.receivePassword()
}

func (cl *PsqlClient) StartReadAhead() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cl.incoming = make(chan pgproto3.FrontendMessage, 64)
	cl.incomingCtx = ctx
	cl.incomingCancel = cancel

	go func() {
		defer close(cl.incoming)
		for {
			msg, err := cl.be.Receive()
			if err != nil {
				cl.incomingErr.Store(&readAheadError{err: err})
				cancel()
				return
			}
			select {
			case cl.incoming <- msg:
			case <-ctx.Done():
				return
			}
			if _, ok := msg.(*pgproto3.Terminate); ok {
				cl.incomingErr.Store(&readAheadError{err: io.EOF})
				cancel()
				return
			}
		}
	}()

	return ctx
}

func (cl *PsqlClient) StopReadAhead() {
	if cl.incomingCancel != nil {
		cl.incomingCancel()
	}
}

func (cl *PsqlClient) readAheadError() error {
	if err := cl.incomingErr.Load(); err != nil {
		return err.err
	}
	return io.EOF
}

func (cl *PsqlClient) Receive() (pgproto3.FrontendMessage, error) {
	if cl.incomingCtx != nil {
		if cl.peekMsg != nil {
			msg := cl.peekMsg
			cl.peekMsg = nil
			return msg, nil
		}

		// Deliver messages already read from the socket even if EOF was read ahead.
		select {
		case msg, ok := <-cl.incoming:
			if ok {
				return cl.logReceivedMessage(msg), nil
			}
		default:
		}
		if cl.incomingCtx.Err() != nil {
			return nil, cl.readAheadError()
		}

		select {
		case msg, ok := <-cl.incoming:
			if ok {
				return cl.logReceivedMessage(msg), nil
			}
			return nil, cl.readAheadError()
		case <-cl.incomingCtx.Done():
			select {
			case msg, ok := <-cl.incoming:
				if ok {
					return cl.logReceivedMessage(msg), nil
				}
			default:
			}
			return nil, cl.readAheadError()
		}
	}
	if cl.peekMsg != nil {
		msg := cl.peekMsg
		cl.peekMsg = nil
		return msg, nil
	}
	msg, err := cl.be.Receive()
	return cl.logReceivedMessage(msg), err
}

func (cl *PsqlClient) logReceivedMessage(msg pgproto3.FrontendMessage) pgproto3.FrontendMessage {
	spqrlog.Zero.Trace().
		Uint("client", cl.ID()).
		Interface("message", msg).
		Msg("received message from client")
	return msg
}

func (cl *PsqlClient) Peek() (pgproto3.FrontendMessage, error) {
	if cl.peekMsg != nil {
		spqrlog.Zero.Debug().
			Uint("client", cl.ID()).
			Interface("message", cl.peekMsg).
			Msg("peek message from client")
		return cl.peekMsg, nil
	}
	msg, err := cl.Receive()
	spqrlog.Zero.Debug().
		Uint("client", cl.ID()).
		Interface("message", msg).
		Err(err).
		Msg("peek message from client")
	if err == nil {
		cl.peekMsg = msg
	}
	return msg, err
}

func (cl *PsqlClient) Flush() error {
	return cl.be.Flush()
}

func (cl *PsqlClient) Send(msg pgproto3.BackendMessage) error {
	spqrlog.Zero.Trace().
		Uint("client", cl.ID()).
		Type("msg-type", msg).
		Msg("sending msg to client")

	cl.be.Send(msg)

	switch msg.(type) {
	case *pgproto3.ReadyForQuery, *pgproto3.ErrorResponse, *pgproto3.AuthenticationCleartextPassword, *pgproto3.AuthenticationOk, *pgproto3.AuthenticationMD5Password, *pgproto3.AuthenticationGSS, *pgproto3.AuthenticationGSSContinue, *pgproto3.AuthenticationSASLFinal, *pgproto3.AuthenticationSASLContinue, *pgproto3.AuthenticationSASL, *pgproto3.CopyInResponse, *pgproto3.CopyOutResponse, *pgproto3.CopyBothResponse:
		return cl.be.Flush()
	default:
		return nil
	}
}

func (cl *PsqlClient) AssignRoute(r *route.Route) error {
	if cl.r != nil {
		return fmt.Errorf("client %p already has assigned route", cl)
	}

	cl.r = r
	return nil
}

func (cl *PsqlClient) AssignServerConn(srv server.Server) error {
	if cl.serverP.Load() != nil {
		return fmt.Errorf("client already has active connection")
	}
	cl.serverP.Store(&srv)
	return nil
}

func (cl *PsqlClient) SwitchServerConn(srv server.Server) error {
	cl.serverP.Store(&srv)
	return nil
}

func (cl *PsqlClient) Route() *route.Route {
	return cl.r
}

func (cl *PsqlClient) DefaultReply() error {
	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
			{
				Name:                 []byte("psql client"),
				TableOID:             0,
				TableAttributeNumber: 0,
				DataTypeOID:          25,
				DataTypeSize:         -1,
				TypeModifier:         -1,
				Format:               0,
			},
		}},
		&pgproto3.DataRow{Values: [][]byte{[]byte("no data")}},
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
		&pgproto3.ReadyForQuery{},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	return nil
}

func (cl *PsqlClient) Close() error {
	spqrlog.Zero.Debug().Uint("client", cl.ID()).Msg("closing client")
	return cl.conn.Close()
}

func (cl *PsqlClient) replySpqrErr(
	e *spqrerror.SpqrError) error {
	var clErrMsg string

	if cl.ReplyClientId {
		clErrMsg = fmt.Sprintf("client %p: error %v", cl, e.Err.Error())
	} else {
		clErrMsg = e.Err.Error()
	}

	return cl.Send(&pgproto3.ErrorResponse{
		Message:       clErrMsg,
		Severity:      "ERROR",
		Hint:          e.ErrHint,
		Detail:        e.ErrDetail,
		InternalQuery: e.InternalQuery,
		Code:          e.ErrorCode,
		Position:      e.Position,
		Where:         e.ErrContext,
	})
}

func (cl *PsqlClient) replyErrMsgHint(
	msg string,
	code string,
	hint string, pos int32) error {
	var clErrMsg string

	if cl.ReplyClientId {
		clErrMsg = fmt.Sprintf("client %p: error %v", cl, msg)
	} else {
		clErrMsg = msg
	}

	return cl.Send(spqrerror.ErrorMsgFromErr(clErrMsg, code, hint, pos))
}

func (cl *PsqlClient) ReplyErrMsg(msg string, code string, pos int32) error {
	if cl.ec != nil {
		cl.ec.ReportError(code)
	}
	return cl.replyErrMsgHint(msg, code, "", pos)
}

func (cl *PsqlClient) ReplyErrMsgPure(e error) error {
	switch er := e.(type) {
	case *spqrerror.SpqrError:
		if cl.ec != nil {
			cl.ec.ReportError(er.ErrorCode)
		}
		return cl.replySpqrErr(er)
	default:
		return cl.ReplyErrMsg(e.Error(), spqrerror.SPQR_UNEXPECTED, 0)
	}
}

func (cl *PsqlClient) ReplyErrWithTxStatus(e error, s txstatus.TXStatus) error {
	if err := cl.ReplyErrMsgPure(e); err != nil {
		return err
	}
	return cl.ReplyRFQ(s)
}

func (cl *PsqlClient) ReplyErr(e error) error {
	if err := cl.ReplyErrMsgPure(e); err != nil {
		return err
	}
	return cl.ReplyRFQ(txstatus.TXIDLE)
}

func (cl *PsqlClient) ReplyErrMsgByCode(code string) error {
	clErrMsg := spqrerror.GetMessageByCode(code)
	if err := cl.ReplyErrMsg(clErrMsg, code, 0); err != nil {
		return err
	}
	return cl.ReplyRFQ(txstatus.TXIDLE)
}

func (cl *PsqlClient) ReplyRFQ(txstatus txstatus.TXStatus) error {
	return cl.Send(&pgproto3.ReadyForQuery{
		TxStatus: byte(txstatus),
	})
}

func (cl *PsqlClient) Shutdown() error {
	for _, msg := range []pgproto3.BackendMessage{
		&pgproto3.ErrorResponse{
			Message: "backend is shutdown, your connection closed",
		},
		&pgproto3.ReadyForQuery{},
	} {
		if err := cl.Send(msg); err != nil {
			return err
		}
	}

	_ = cl.Unroute()

	return cl.conn.Close()
}

func (cl *PsqlClient) CancelMsg() *pgproto3.CancelRequest {
	return cl.csm
}

func (cl *PsqlClient) CancelPID() uint32 {
	return cl.cancelPid
}

var _ RouterClient = &PsqlClient{}

type FakeClient struct {
	RouterClient

	lastError error
}

func (f *FakeClient) Usr() string {
	return DefaultUsr
}

func (f *FakeClient) DB() string {
	return DefaultDB
}

func (f *FakeClient) Rule() *config.FrontendRule {
	return &config.FrontendRule{
		Usr: DefaultUsr,
		DB:  DefaultDB,
	}
}

func NewFakeClient() *FakeClient {
	return &FakeClient{}
}

func (f *FakeClient) ID() uint {
	return spqrlog.GetPointer(f)
}

// AllocParams implements [RouterClient].
func (f *FakeClient) AllocParams() pool.ConnAllocParams {
	return pool.ConnAllocParams{
		Clid: f.ID(),
	}
}

func (f *FakeClient) Receive() (pgproto3.FrontendMessage, error) {
	return &pgproto3.Query{}, nil
}

func (f *FakeClient) Peek() (pgproto3.FrontendMessage, error) {
	return &pgproto3.Query{}, nil
}

func (f *FakeClient) Send(_ pgproto3.BackendMessage) error {
	return nil
}

func (f *FakeClient) ReplyErrMsgPure(e error) error {
	spqrlog.Zero.Error().Err(e).Msg("sql init error")
	f.lastError = e
	return nil
}

func (f *FakeClient) LastError() error {
	return f.lastError
}

var _ RouterClient = &FakeClient{}

func NewNoopClient(clientInfo *routerproto.ClientInfo, rAddr string) NoopClient {
	client := NoopClient{
		id:     uint(clientInfo.ClientId),
		user:   clientInfo.User,
		dbname: clientInfo.Dbname,
		dsname: clientInfo.Dsname,
		rAddr:  rAddr,
		shards: make([]shard.ShardHostInstance, len(clientInfo.Shards)),
	}
	for _, shardInfo := range clientInfo.Shards {
		client.shards = append(client.shards, MockShard{instance: MockDBInstance{hostname: shardInfo.Instance.Hostname}})
	}
	return client
}

type NoopClient struct {
	client.Client
	id     uint
	user   string
	dbname string
	dsname string
	shards []shard.ShardHostInstance
	rAddr  string
}

func (c NoopClient) ID() uint {
	return c.id
}

func (c NoopClient) Usr() string {
	return c.user
}

func (c NoopClient) DB() string {
	return c.dbname
}

func (c NoopClient) RAddr() string {
	return c.rAddr
}

func (c NoopClient) Shards() []shard.ShardHostInstance {
	return c.shards
}

func (c NoopClient) Conn() net.Conn {
	return nil
}

func (c NoopClient) CancelPID() uint32 {
	return 100
}

type MockShard struct {
	shard.ShardHostInstance

	instance MockDBInstance
}

func (s MockShard) Instance() conn.DBInstance {
	return s.instance
}

type MockDBInstance struct {
	conn.DBInstance

	hostname string
}

func (dbi MockDBInstance) Hostname() string {
	return dbi.hostname
}

var _ client.ClientInfo = &NoopClient{}
var _ shard.ShardHostInstance = &MockShard{}
var _ conn.DBInstance = &MockDBInstance{}
