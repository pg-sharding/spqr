package server

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/planopts"
	"github.com/pg-sharding/spqr/pkg/pool"
	"github.com/pg-sharding/spqr/pkg/prepstatement"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/xproto"
)

type ShardState int

const (
	DatarowState = ShardState(iota)
	ShardCCState
	ShardCopyState
	ShardRFQState
	ErrorState
)

type MultishardState int

const (
	InitialState = MultishardState(iota)
	RunningState
	ServerErrorState
	CommandCompleteState
	CopyInState
	CopyOutState
)

type MultiShardServer struct {
	// The query goroutine owns activeShards. Protect its mutations and
	// snapshots used by concurrent SHOW clients and cancellation requests.
	activeShardsMu sync.Mutex
	activeShards   []shard.ShardHostInstance

	states []ShardState

	multistate MultishardState

	dataRowCnt int

	pool pool.ConnectionProvider

	status txstatus.TXStatus

	prefetchMp map[string][]pgproto3.BackendMessage

	copyBuf []*pgproto3.CopyOutResponse
}

// ToMultishard implements Server.
func (m *MultiShardServer) ToMultishard() Server {
	return m
}

func NewMultiShardServer(pool pool.ConnectionProvider) (Server, error) {
	ret := &MultiShardServer{
		pool:         pool,
		activeShards: []shard.ShardHostInstance{},
		prefetchMp:   map[string][]pgproto3.BackendMessage{},
	}

	return ret, nil
}

func NewMultiShardServerFromShard(pool pool.ConnectionProvider, sh shard.ShardHostInstance) Server {
	return &MultiShardServer{
		pool: pool,
		activeShards: []shard.ShardHostInstance{
			sh,
		},
		multistate: InitialState,
		dataRowCnt: 0,
		states:     []ShardState{ShardRFQState},
		status:     sh.TxStatus(),

		prefetchMp: map[string][]pgproto3.BackendMessage{},
	}
}

// HasPrepareStatement implements Server.
func (m *MultiShardServer) HasPrepareStatement(hash uint64, shardId uint) (bool, *prepstatement.PreparedStatementDescriptor) {
	for _, shard := range m.activeShards {
		if shard.ID() == shardId {
			return shard.HasPrepareStatement(hash, shardId)
		}
	}
	return false, nil
}

// StorePrepareStatement implements Server.
func (m *MultiShardServer) StorePrepareStatement(hash uint64, shardId uint, d *prepstatement.PreparedStatementDefinition, rd *prepstatement.PreparedStatementDescriptor) error {
	for _, shard := range m.activeShards {
		if shard.ID() == shardId {
			return shard.StorePrepareStatement(hash, shardId, d, rd)
		}
	}
	return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "shard \"%d\" not found", shardId)
}

// DataPending implements Server.
func (m *MultiShardServer) DataPending() bool {
	for _, shard := range m.activeShards {
		if shard.DataPending() {
			return true
		}
	}
	return false
}

func (m *MultiShardServer) Reset() error {
	return nil
}

func (m *MultiShardServer) expandGangUtil(params pool.ConnAllocParams,
	shkey kr.ShardKey, deployTX bool) error {
	for _, piv := range m.activeShards {
		if piv.SHKey().Name == shkey.Name {

			spqrlog.ForClient(m.pool).Debug().Uint("shard-id", piv.ID()).Msg("reuse  gang member")

			/* todo: multi-slice server can use multiple connections to shard. */
			return nil
		}
	}
	sh, err := m.pool.ConnectionWithTSA(params, shkey)
	if err != nil {
		return err
	}

	spqrlog.ForClient(m.pool).Debug().Uint("shard-id", sh.ID()).Msg("acquired gang member")

	if deployTX {
		retst, err := shard.DeployTxOnShard(sh, &pgproto3.Query{
			String: "BEGIN",
		}, "multishard gang dispatch", txstatus.TXACT)

		if err != nil {
			return err
		} else if retst != txstatus.TXACT {
			return fmt.Errorf("failed to expand transaction on shard")
		}
	}

	m.activeShardsMu.Lock()
	m.activeShards = append(m.activeShards, sh)
	m.activeShardsMu.Unlock()

	return nil
}

func (m *MultiShardServer) AllocateGangMember(params pool.ConnAllocParams, shkey kr.ShardKey) error {
	if err := m.expandGangUtil(params, shkey, false); err != nil {
		return err
	}
	m.states = append(m.states, ShardRFQState)
	m.multistate = InitialState
	m.dataRowCnt = 0

	return nil
}

func (m *MultiShardServer) ExpandGang(params pool.ConnAllocParams, shkey kr.ShardKey, deployTX bool) error {
	if err := m.expandGangUtil(params, shkey, deployTX); err != nil {
		return err
	}
	m.states = append(m.states, m.states[0])
	return nil
}

/* Unattach shard server connection pointed by shard key. */
func (m *MultiShardServer) UnRouteShard(sh kr.ShardKey) (shard.ShardHostInstance, error) {
	m.activeShardsMu.Lock()
	defer m.activeShardsMu.Unlock()

	for i, activeShard := range m.activeShards {
		if activeShard.Name() == sh.Name {
			m.activeShards = slices.Delete(m.activeShards, i, i+1)
			return activeShard, nil
		}
	}

	return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "unrouted datashard does not match any of active")
}

func (m *MultiShardServer) Name() string {
	var inp []string
	for _, sh := range m.activeShards {
		inp = append(inp, fmt.Sprintf("%d", sh.ID()))
	}
	return strings.Join(inp, ",")
}

func (m *MultiShardServer) Send(msg pgproto3.FrontendMessage) error {
	for _, shard := range m.activeShards {
		spqrlog.ForClient(m.pool).Debug().
			Uint("shard", shard.ID()).
			Interface("message", msg).
			Msg("sending message to shard")
		if err := shard.Send(msg); err != nil {
			spqrlog.ForClient(m.pool).Error().Err(err).Msg("")
			return err
		}
	}

	return nil
}

func shardError(msg *pgproto3.ErrorResponse) *spqrerror.SpqrError {
	return spqrerror.New(msg.Code, msg.Message).
		Pos(msg.Position).
		Query(msg.InternalQuery).
		Detail(msg.Detail).
		Hint(msg.Hint).
		Context(msg.Where)
}

func (m *MultiShardServer) PrefetchUntilCommandComplete(shkey kr.ShardKey) error {
	anyShard := false
	for _, shard := range m.activeShards {
		if shard.SHKey().Name != shkey.Name {
			continue
		}
		for {
			msg, err := shard.Receive()
			if err != nil {
				return err
			}
			if resp, ok := msg.(*pgproto3.ErrorResponse); ok {
				return shardError(resp)
			}

			cpQ, err := xproto.CopyBackendMsg(msg)
			if err != nil {
				return err
			}

			m.prefetchMp[shkey.Name] = append(m.prefetchMp[shkey.Name],
				cpQ)

			switch msg.(type) {
			case *pgproto3.PortalSuspended, *pgproto3.CommandComplete:
				return nil
			default:
				// ok
			}
		}
	}
	if !anyShard {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "attempt to send message to nonexistent datashard \"%s\"", shkey.Name)
	}
	return nil
}

func (m *MultiShardServer) PrefetchResult(shkey kr.ShardKey, syncCnt uint) error {
	anyShard := false
	wasErr := false
	var shardErr *pgproto3.ErrorResponse
	for _, shard := range m.activeShards {
		if shard.SHKey().Name != shkey.Name {
			continue
		}
		for {
			msg, err := shard.Receive()
			if err != nil {
				return err
			}
			switch v := msg.(type) {
			case *pgproto3.ReadyForQuery:
				wasErr = wasErr || txstatus.TXStatus(v.TxStatus) == txstatus.TXERR
				syncCnt--
			case *pgproto3.ErrorResponse:
				shardErr = v
			default:
				// ok
			}

			cpQ, err := xproto.CopyBackendMsg(msg)
			if err != nil {
				return err
			}

			m.prefetchMp[shkey.Name] = append(m.prefetchMp[shkey.Name],
				cpQ)

			if syncCnt == 0 {
				if wasErr {
					if shardErr == nil {
						return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "cross shard linearizable deploy failed")
					}
					return shardError(shardErr)
				}
				return nil
			}
		}
	}
	if !anyShard {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "attempt to send message to nonexistent datashard \"%s\"", shkey.Name)
	}
	return nil
}

func (m *MultiShardServer) internalShardSync(i int) int64 {
	b := int64(0)
	if msgs, ok := m.prefetchMp[m.activeShards[i].Name()]; ok {
		b = b + int64(len(msgs))
	}
	// all shards should be in rfq state
	return m.activeShards[i].Sync() + b
}

func (m *MultiShardServer) internalReceiveShard(i int) (pgproto3.BackendMessage, error) {

	if msgs, ok := m.prefetchMp[m.activeShards[i].Name()]; ok {
		msg, msgs := msgs[0], msgs[1:]

		if len(msgs) > 0 {
			m.prefetchMp[m.activeShards[i].Name()] = msgs
		} else {
			delete(m.prefetchMp, m.activeShards[i].Name())
		}
		return msg, nil
	}
	// all shards should be in rfq state
	return m.activeShards[i].Receive()
}

func (m *MultiShardServer) SendShard(msg pgproto3.FrontendMessage, shkey kr.ShardKey) error {
	anyShard := false
	for _, shard := range m.activeShards {
		if shard.SHKey().Name != shkey.Name {
			continue
		}
		anyShard = true
		spqrlog.ForClient(m.pool).Debug().
			Uint("shard", shard.ID()).
			Interface("message", msg).
			Msg("sending message to shard")
		if err := shard.Send(msg); err != nil {
			spqrlog.ForClient(m.pool).Error().Err(err).Msg("")
			return err
		}
	}

	if !anyShard {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "attempt to send message to nonexistent datashard \"%s\"", shkey.Name)
	}
	return nil
}

func NewMultiShardSyncBrokenError() *spqrerror.SpqrError {
	return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "multishard state is out of sync")
}

func (m *MultiShardServer) Receive(o *planopts.PlanOpts) (pgproto3.BackendMessage, uint, error) {

	rewriteCCTag := o == nil || !o.ResultRelationIsRef

	switch m.multistate {
	case ServerErrorState:
		m.multistate = InitialState
		return &pgproto3.ReadyForQuery{
			TxStatus: byte(txstatus.TXIDLE), // XXX : fix this
		}, 0, nil
	case InitialState:

		m.dataRowCnt = 0
		modifyCnt := int64(0)
		var anyCCTag []byte

		m.copyBuf = nil
		var saveRd *pgproto3.RowDescription
		var saveCC *pgproto3.CommandComplete
		var saveBC *pgproto3.BindComplete
		var saveRFQ *pgproto3.ReadyForQuery
		var saveCIn *pgproto3.CopyInResponse
		var saveCopyOut *pgproto3.CopyOutResponse
		/* Step one: ensure all shard backend are started */

		for i := range m.activeShards {

			/* maybe query ass partially dispatched */
			if m.internalShardSync(i) == 0 {
				continue
			}
			for {
				msg, err := m.internalReceiveShard(i)
				if err != nil {
					spqrlog.ForClient(m.pool).Info().
						Uint("shard", m.activeShards[i].ID()).
						Err(err).
						Msg("multishard server: encountered error while reading from shard")
					m.states[i] = ErrorState
					m.multistate = ServerErrorState
					return nil, uint(i), err
				}

				spqrlog.ForClient(m.pool).Debug().
					Interface("message", msg).
					Uint("shard", m.activeShards[i].ID()).
					Msg("multishard server init: received message from shard")

				switch retMsg := msg.(type) {
				case *pgproto3.ParseComplete:
					// that's ok
					continue
				case *pgproto3.BindComplete:
					// that's also ok
					/* We should not expect any describe or row description by default. */
					m.states[i] = DatarowState
					saveBC = retMsg
				case *pgproto3.CopyInResponse:
					if m.multistate != InitialState && m.multistate != CopyInState {
						return nil, 0, NewMultiShardSyncBrokenError()
					}
					m.states[i] = ShardCopyState
					m.multistate = CopyInState
					saveCIn = retMsg

				case *pgproto3.CopyOutResponse:
					if m.multistate != InitialState && m.multistate != CopyOutState {
						return nil, 0, NewMultiShardSyncBrokenError()
					}
					m.states[i] = ShardCopyState
					m.multistate = CopyOutState
					saveCopyOut = retMsg
				case *pgproto3.CommandComplete:
					m.states[i] = ShardCCState
					saveCC = retMsg

					if rewriteCCTag {
						if p, ok := strings.CutPrefix(string(retMsg.CommandTag), "UPDATE"); ok {
							cnt, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
							if err != nil {
								return nil, 0, err
							}
							modifyCnt += cnt
							anyCCTag = []byte("UPDATE")
						} else {
							if p, ok := strings.CutPrefix(string(retMsg.CommandTag), "DELETE"); ok {
								cnt, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
								if err != nil {
									return nil, 0, err
								}
								modifyCnt += cnt
								anyCCTag = []byte("DELETE")
							}
						}
					} else {
						anyCCTag = retMsg.CommandTag
					}
				case *pgproto3.RowDescription:
					m.states[i] = DatarowState
					saveRd = retMsg // all should be same
				case *pgproto3.ReadyForQuery:
					if m.multistate != InitialState {
						return nil, 0, NewMultiShardSyncBrokenError()
					}
					m.states[i] = ShardRFQState
					saveRFQ = retMsg
				case *pgproto3.ParameterStatus:
					m.states[i] = DatarowState
					// ignore
					// XXX: do not ignore
					continue
				case *pgproto3.NoticeResponse:
					// thats ok
					continue

				case *pgproto3.ErrorResponse:

					if m.multistate != InitialState {
						return nil, 0, NewMultiShardSyncBrokenError().
							Detail(retMsg.Detail).
							Code(retMsg.Code).
							Context(retMsg.Where).
							Hint(retMsg.Hint)
					}
					m.states[i] = ErrorState
					m.multistate = ServerErrorState
					return msg, uint(i), nil
				default:

					m.states[i] = ErrorState
					m.multistate = ServerErrorState
					// sync is broken
					return nil, 0, NewMultiShardSyncBrokenError()
				}
				break
			}
		}

		if anyCCTag != nil {
			if rewriteCCTag {
				anyCCTag = fmt.Appendf(anyCCTag, " %d", modifyCnt)
			}
			saveCC.CommandTag = anyCCTag
		}

		if saveCC != nil {
			m.multistate = InitialState
			return saveCC, 0, nil
		}
		if saveRFQ != nil {
			m.multistate = InitialState
			return saveRFQ, 0, nil
		}
		if saveBC != nil {
			m.multistate = RunningState
			return saveBC, 0, nil
		}
		if m.multistate == CopyInState {
			m.multistate = RunningState
			return saveCIn, 0, nil
		}

		if m.multistate == CopyOutState {
			m.multistate = RunningState
			return saveCopyOut, 0, nil
		}

		m.multistate = RunningState
		if saveRd != nil {
			return saveRd, 0, nil
		}
		return &pgproto3.ReadyForQuery{
			TxStatus: byte(m.TxStatus()),
		}, 0, nil
	case CopyInState:
		fallthrough
	case CopyOutState:
		return nil, 0, NewMultiShardSyncBrokenError()
	case RunningState:
		anyCCTag := []byte{}
		ccRewrite := false
		ccSelect := false
		modifyCnt := int64(0)
		/* Step two: fetch all datarow messages */
		for i := range m.activeShards {
			// some shards may be in cc state

			if m.states[i] == ShardCCState {
				continue
			}
			if m.internalShardSync(i) == 0 {
				continue
			}

			msg, err := m.internalReceiveShard(i)

			if err != nil {
				spqrlog.ForClient(m.pool).Info().
					Uint("shard", m.activeShards[i].ID()).
					Err(err).
					Msg("multishard server: encountered error while reading from shard")
				m.states[i] = ErrorState
				m.multistate = ServerErrorState
				return nil, 0, err
			}

			switch mTpd := msg.(type) {
			case *pgproto3.ErrorResponse:
				m.states[i] = ErrorState
				m.multistate = ServerErrorState
				return msg, uint(i), nil
			case *pgproto3.DataRow:
				m.dataRowCnt += 1

				return msg, uint(i), nil
			case *pgproto3.CommandComplete:
				//
				anyCCTag = mTpd.CommandTag

				if rewriteCCTag {
					ccSelect = strings.HasPrefix(string(mTpd.CommandTag), "SELECT")

					if p, ok := strings.CutPrefix(string(mTpd.CommandTag), "UPDATE"); ok {
						cnt, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
						if err != nil {
							return nil, 0, err
						}
						modifyCnt += cnt
						ccRewrite = true
						anyCCTag = []byte("UPDATE")
					} else {
						if p, ok := strings.CutPrefix(string(mTpd.CommandTag), "DELETE"); ok {
							cnt, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
							if err != nil {
								return nil, 0, err
							}
							modifyCnt += cnt
							ccRewrite = true
							anyCCTag = []byte("DELETE")
						}
					}
				}

				m.states[i] = ShardCCState
			case *pgproto3.ReadyForQuery:
				m.states[i] = ErrorState
				m.multistate = ServerErrorState
				// sync is broken
				return nil, 0, NewMultiShardSyncBrokenError()
			default:
				return msg, uint(i), nil
			}
		}
		// all shard are in RFQ state
		m.multistate = CommandCompleteState
		if m.dataRowCnt != 0 && ccSelect {
			anyCCTag = fmt.Appendf(nil, "SELECT %d", m.dataRowCnt)
		} else if anyCCTag != nil && ccRewrite {
			anyCCTag = fmt.Appendf(anyCCTag, " %d", modifyCnt)
		}

		return &pgproto3.CommandComplete{
			CommandTag: anyCCTag,
		}, 0, nil
	case CommandCompleteState:
		spqrlog.ForClient(m.pool).Info().Msg("multishard server: enter rfq await mode")
		cntTXAct := 0
		cntUnSync := 0

		/* Step tree: fetch all datarow msgs */
		for i := range m.activeShards {
			// all shards shall be in cc state
			spqrlog.ForClient(m.pool).Info().Uint("shard", m.activeShards[i].ID()).Msg("multishard server: await server")

			if m.internalShardSync(i) == 0 {
				continue
			}

			cntUnSync++

			if m.states[i] != ShardCCState {
				return nil, 0, NewMultiShardSyncBrokenError()
			}

			if err := func() error {
				for {
					msg, err := m.internalReceiveShard(i)
					if err != nil {
						return err
					}

					switch q := msg.(type) {
					case *pgproto3.ReadyForQuery:
						if q.TxStatus == byte(txstatus.TXACT) {
							cntTXAct++
						}
						m.states[i] = ShardRFQState
						return nil
					default:
						// sync is broken
						return NewMultiShardSyncBrokenError()
					}
				}
			}(); err != nil {
				spqrlog.ForClient(m.pool).Info().
					Uint("shard", m.activeShards[i].ID()).
					Err(err).
					Msg("multishard server: encountered error while reading from shard")
				m.states[i] = ErrorState
				m.multistate = ServerErrorState
				return nil, 0, err
			}
		}

		m.multistate = InitialState
		m.status = txstatus.TXIDLE
		switch cntTXAct {
		case 0:
			return &pgproto3.ReadyForQuery{
				TxStatus: byte(m.TxStatus()), // XXX : fix this
			}, 0, nil
		case cntUnSync:
			return &pgproto3.ReadyForQuery{
				TxStatus: byte(txstatus.TXACT), // XXX : fix this
			}, 0, nil
		default:
			m.multistate = ServerErrorState
			return nil, 0, fmt.Errorf("multishard server: unsync in tx status among shard connections")
		}
	}

	return nil, 0, nil
}

func (m *MultiShardServer) ReceiveShard(shardId uint) (pgproto3.BackendMessage, error) {
	for i, shard := range m.activeShards {
		if shard.ID() == shardId {
			return m.internalReceiveShard(i)
		}
	}
	return nil, spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "cannot find shard \"%d\"", shardId)
}

func (m *MultiShardServer) Cleanup(rule *config.FrontendRule) error {
	if m.TxStatus() == txstatus.TXIDLE {
		return spqrerror.NewByCode(spqrerror.SPQR_UNEXPECTED).Detail("multishard server tx status idle on cleanup")
	}
	var firstErr error
	for _, sh := range m.activeShards {
		if err := sh.Cleanup(rule); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

func (m *MultiShardServer) Sync() int64 {
	var syncCount int64
	for i := range m.activeShards {
		syncCount += m.internalShardSync(i)
	}
	return syncCount
}

func (m *MultiShardServer) Cancel() error {
	var errs []error
	for _, sh := range m.Datashards() {
		if err := sh.Cancel(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("errors occurred during cancel: %w", fmt.Errorf("%v", errs))
	}
	return nil
}

// CancellableIDs implements [Server].
func (m *MultiShardServer) CancellableIDs() []uint32 {
	var ids []uint32
	for _, sh := range m.Datashards() {
		ids = append(ids, sh.CancellableIDs()...)
	}
	return ids
}

func (m *MultiShardServer) SetTxStatus(tx txstatus.TXStatus) {
	m.status = tx
}

func (m *MultiShardServer) TxStatus() txstatus.TXStatus {
	if len(m.activeShards) == 0 {
		return txstatus.TXIDLE
	}
	/* should be equal beyond all connections */
	return m.activeShards[0].TxStatus()
}

func (m *MultiShardServer) Datashards() []shard.ShardHostInstance {
	m.activeShardsMu.Lock()
	defer m.activeShardsMu.Unlock()

	return slices.Clone(m.activeShards)
}

var _ Server = &MultiShardServer{}
