package poolmgr

import (
	"fmt"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/pool"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/client"
)

type GangMgr interface {
	txstatus.TxStatusMgr

	ActiveShards() []kr.ShardKey
	ActiveShardsReset()

	SyncCount() int64

	DataPending() bool

	CleanupConnection(pool.MultiShardTSAPool, shard.ShardHostInstance) error

	Client() client.RouterClient
}

type PoolMgr interface {
	TXEndCB(gangMgr GangMgr) error

	ValidateGangChange(gangMgr GangMgr) bool
	ConnectionActive(gangMgr GangMgr) bool
}

// TODO : unit tests
func UnrouteCommon(
	g GangMgr,
	cl client.RouterClient,
	sh []kr.ShardKey) error {
	var anyerr error
	anyerr = nil

	serv := cl.Server()

	if serv == nil {
		/* If there is nothing to unroute, return */
		return nil
	}

	/* XXX: this block duplicates gang cleanup logic, however do not remove this untill next stable release */
	if serv.TxStatus() != txstatus.TXIDLE {
		if err := serv.Cleanup(&config.FrontendRule{
			PoolRollback: true,
		}); err != nil {
			anyerr = err
		}
	}

	for _, shkey := range sh {
		spqrlog.ForClient(cl).Debug().
			Uint("client", cl.ID()).
			Uint("shardn", spqrlog.GetPointer(serv)).
			Str("key", shkey.Name).
			Msg("client unrouting from datashard")
		if v, err := serv.UnRouteShard(shkey); err != nil {
			if anyerr == nil {
				anyerr = err
			}
		} else {
			if err := g.CleanupConnection(cl.Route().MultiShardPool(), v); err != nil {

				spqrlog.ForClient(cl).Error().
					Uint("client", cl.ID()).
					Uint("shardn", spqrlog.GetPointer(serv)).
					Str("key", shkey.Name).
					Err(err).
					Msg("error returning connection to pool")

				if anyerr == nil {
					anyerr = err
				}
			}
		}
	}

	if anyerr != nil {
		for _, v := range serv.Datashards() {
			_ = cl.Route().MultiShardPool().Put(v)
		}
	} else if len(serv.Datashards()) != 0 {
		if err := serv.Reset(); err != nil {
			return err
		}
	}

	_ = cl.Unroute()

	return anyerr
}

type TxConnManager struct {
}

func NewTxConnManager() *TxConnManager {
	return &TxConnManager{}
}

// TODO : unit tests
func (t *TxConnManager) ConnectionActive(gangMgr GangMgr) bool {
	return gangMgr.ActiveShards() != nil
}

// TODO : unit tests
func (t *TxConnManager) ValidateGangChange(gangMgr GangMgr) bool {
	spqrlog.ForClient(gangMgr.Client()).Debug().
		Uint("client", gangMgr.Client().ID()).
		Int("shards", len(gangMgr.ActiveShards())).
		Int64("sync-count", gangMgr.SyncCount()).
		Bool("data pending", gangMgr.DataPending()).
		Msg("client validate rerouting of TX")

	if gangMgr.SyncCount() != 0 || gangMgr.DataPending() {
		return false
	}

	return gangMgr.ActiveShards() == nil || gangMgr.TxStatus() == txstatus.TXIDLE
}

// TODO : unit tests
func (t *TxConnManager) TXEndCB(rst GangMgr) error {
	ash := rst.ActiveShards()
	spqrlog.ForClient(rst.Client()).Debug().
		Uint("client", rst.Client().ID()).
		Msg("client end of transaction, unrouting from active shards")
	rst.ActiveShardsReset()

	return UnrouteCommon(rst, rst.Client(), ash)
}

type SessConnManager struct {
}

func (s *SessConnManager) TXEndCB(_ GangMgr) error {
	return nil
}

// TODO : unit tests
func (s *SessConnManager) ConnectionActive(rst GangMgr) bool {
	return rst.ActiveShards() != nil
}

// TODO : unit tests
func (s *SessConnManager) ValidateGangChange(rst GangMgr) bool {
	return rst.ActiveShards() == nil
}

func NewSessConnManager() *SessConnManager {
	return &SessConnManager{}
}

type VirtualConnManager struct {
}

// ConnectionActive implements PoolMgr.
func (v *VirtualConnManager) ConnectionActive(_ GangMgr) bool {
	return true
}

// TXEndCB implements PoolMgr.
func (v *VirtualConnManager) TXEndCB(_ GangMgr) error {
	return nil
}

// ValidateGangChange implements PoolMgr.
func (v *VirtualConnManager) ValidateGangChange(_ GangMgr) bool {
	return false
}

// TODO : unit tests
func MatchConnectionPooler(client client.RouterClient) (PoolMgr, error) {
	switch client.Rule().PoolMode {
	case config.PoolModeSession:
		return NewSessConnManager(), nil
	case config.PoolModeTransaction:
		return NewTxConnManager(), nil
	case config.PoolModeVirtual:
		return &VirtualConnManager{}, nil
	default:
		for _, msg := range []pgproto3.BackendMessage{
			&pgproto3.ErrorResponse{
				Message:  fmt.Sprintf("unknown route pool mode for client %v", client.ID()),
				Severity: "ERROR",
			},
		} {
			if err := client.Send(msg); err != nil {
				return nil, err
			}
		}

		return nil, fmt.Errorf("unknown pool mode %v", client.Rule().PoolMode)
	}
}
