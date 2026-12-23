package server

import (
	"fmt"
	"sync/atomic"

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

var ErrShardUnavailable = fmt.Errorf("shard is unavailable, try again later")

type ShardServer struct {
	pool     pool.ConnectionProvider
	shard    atomic.Pointer[shard.ShardHostInstance]
	prefetch []pgproto3.BackendMessage
}

// ToMultishard implements Server.
func (srv *ShardServer) ToMultishard() Server {
	return NewMultiShardServerFromShard(srv.pool, *srv.shard.Load())
}

// ExpandGang implements Server.
func (srv *ShardServer) ExpandGang(_ pool.ConnAllocParams, _ kr.ShardKey, _ bool) error {
	return fmt.Errorf("expanding gang on single shard server in unsupported")
}

// DataPending implements Server.
func (srv *ShardServer) DataPending() bool {
	v := srv.shard.Load()
	if v == nil {
		return false
	}
	return (*v).DataPending()
}

func NewShardServer(spool pool.ConnectionProvider) *ShardServer {
	return &ShardServer{
		pool:  spool,
		shard: atomic.Pointer[shard.ShardHostInstance]{},
	}
}

// TODO : unit tests
func (srv *ShardServer) HasPrepareStatement(hash uint64, shardId uint) (bool, *prepstatement.PreparedStatementDescriptor) {
	b, rd := (*srv.shard.Load()).HasPrepareStatement(hash, shardId)
	return b, rd
}

func (srv *ShardServer) Name() string {
	v := srv.shard.Load()
	if v == nil {
		return ""
	}
	return (*v).Name()
}

// TODO : unit tests
func (srv *ShardServer) StorePrepareStatement(hash uint64, shardId uint, def *prepstatement.PreparedStatementDefinition, rd *prepstatement.PreparedStatementDescriptor) error {
	return (*srv.shard.Load()).StorePrepareStatement(hash, shardId, def, rd)
}

// TODO : unit tests
func (srv *ShardServer) Sync() int64 {
	v := srv.shard.Load()
	if v == nil {
		return 0
	}
	return (*v).Sync() + int64(len(srv.prefetch))
}

// TODO : unit tests
func (srv *ShardServer) Reset() error {
	// todo there are no shard writes, so use rLock
	v := srv.shard.Load()
	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "reset shard connection: %s", ErrShardUnavailable)
	}

	err := srv.pool.Put(*v)

	srv.shard.Store(nil)

	return err
}

// TODO : unit tests
func (srv *ShardServer) UnRouteShard(shkey kr.ShardKey) (shard.ShardHostInstance, error) {
	v := srv.shard.Load()
	if v == nil {
		return nil, nil
	}

	srv.shard.Store(nil)

	if (*v).SHKey().Name != shkey.Name {
		return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "active datashard does not match unrouted: %v != %v", (*v).SHKey().Name, shkey.Name)
	}
	return *v, nil
}

// TODO : unit tests
func (srv *ShardServer) AllocateGangMember(params pool.ConnAllocParams, shkey kr.ShardKey) error {
	v := srv.shard.Load()
	if v != nil {
		return fmt.Errorf("single datashard " +
			"server does not support more than 1 datashard connection simultaneously")
	}

	if val, err := srv.pool.ConnectionWithTSA(params, shkey); err != nil {
		return err
	} else {
		srv.shard.Store(&val)
	}

	return nil
}

// TODO : unit tests
func (srv *ShardServer) Send(query pgproto3.FrontendMessage) error {
	v := srv.shard.Load()

	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "send to shard: %s", ErrShardUnavailable)
	}
	spqrlog.ForClient(srv.pool).Trace().
		Uint("single-shard", (*v).ID()).
		Type("query-type", query).
		Msg("single-shard sending msg to server")

	return (*v).Send(query)
}

// TODO : unit tests
func (srv *ShardServer) SendShard(query pgproto3.FrontendMessage, shkey kr.ShardKey) error {
	v := srv.shard.Load()
	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "send to shard %q: %s", shkey.Name, ErrShardUnavailable)
	}
	localKey := (*v).SHKey().Name
	if localKey != shkey.Name {
		return spqrerror.Newf(spqrerror.SPQR_CROSS_SHARD_QUERY, "mismatched single-shard destination: %s vs %s", localKey, shkey.Name)
	}
	return srv.Send(query)
}

func (srv *ShardServer) PrefetchResult(_ kr.ShardKey, _ uint) error {
	return nil
}

func (srv *ShardServer) PrefetchUntilCommandComplete(_ kr.ShardKey) error {
	for {

		msg, err := (*srv.shard.Load()).Receive()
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

		srv.prefetch = append(srv.prefetch,
			cpQ)

		switch msg.(type) {
		case *pgproto3.PortalSuspended, *pgproto3.CommandComplete:

			srv.prefetch = append(srv.prefetch,
				&pgproto3.ReadyForQuery{
					TxStatus: byte(srv.TxStatus()),
				})

			return nil
		default:
			// ok
		}
	}
}

// TODO : unit tests
func (srv *ShardServer) Receive(*planopts.PlanOpts) (pgproto3.BackendMessage, uint, error) {
	var msg pgproto3.BackendMessage

	if len(srv.prefetch) != 0 {
		msg, srv.prefetch = srv.prefetch[0], srv.prefetch[1:]
		return msg, 0, nil
	}

	msg, err := (*srv.shard.Load()).Receive()
	spqrlog.ForClient(srv.pool).Trace().
		Uint("single-shard", (*srv.shard.Load()).ID()).
		Type("message-type", msg).
		Str("txstatus", srv.TxStatus().String()).
		Uints("shards", shard.ShardIDs(srv.Datashards())).
		Err(err).
		Msg("single-shard receiving msg from server")

	return msg, 0, err
}

// TODO : unit tests
func (srv *ShardServer) ReceiveShard(shardId uint) (pgproto3.BackendMessage, error) {
	v := srv.shard.Load()
	if v == nil {
		return nil, spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "receive from shard: %s", ErrShardUnavailable)
	}
	if (*v).ID() != shardId {
		return nil, spqrerror.NewByCode(spqrerror.SPQR_NO_DATASHARD)
	}
	msg, _, err := srv.Receive(nil)
	return msg, err
}

// TODO : unit tests
func (srv *ShardServer) Cleanup(rule *config.FrontendRule) error {
	v := srv.shard.Load()
	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "clean up shard connection: %s", ErrShardUnavailable)
	}
	return srv.cleanupLockFree(*v, rule)
}

// TODO : unit tests
func (srv *ShardServer) cleanupLockFree(v shard.ShardHostInstance, rule *config.FrontendRule) error {
	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "clean up shard connection (missing host): %s", ErrShardUnavailable)
	}
	return v.Cleanup(rule)
}

// TODO : unit tests
func (srv *ShardServer) Cancel() error {
	v := srv.shard.Load()
	if v == nil {
		return spqrerror.Newf(spqrerror.SPQR_NO_DATASHARD, "cancel shard query: %s", ErrShardUnavailable)
	}
	return (*v).Cancel()
}

// CancellableIDs implements [Server].
func (srv *ShardServer) CancellableIDs() []uint32 {
	v := srv.shard.Load()
	if v == nil {
		return nil
	}
	return (*v).CancellableIDs()
}

// TODO : unit tests
func (srv *ShardServer) SetTxStatus(tx txstatus.TXStatus) {
	v := srv.shard.Load()
	if v != nil {
		(*v).SetTxStatus(tx)
	}
}

// TODO : unit tests
func (srv *ShardServer) TxStatus() txstatus.TXStatus {
	v := srv.shard.Load()
	if v == nil {
		return txstatus.TXERR
	}
	return (*v).TxStatus()
}

// TODO : unit tests
func (srv *ShardServer) Datashards() []shard.ShardHostInstance {
	var rv []shard.ShardHostInstance
	v := srv.shard.Load()

	if v != nil {
		rv = []shard.ShardHostInstance{*v}
	}

	return rv
}

var _ Server = &ShardServer{}
