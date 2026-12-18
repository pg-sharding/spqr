package qdb

import (
	"context"
	"encoding/json"
	"os"
	"sync/atomic"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
)

type MemPgQDB struct {
	*MemQDB

	stateKeeper *PgDCStateKeeper
}

var _ XQDB = &MemPgQDB{}
var _ XDCStateKeeper = &MemPgQDB{}

func NewMemPgQDB(backupPath string) (*MemPgQDB, error) {
	memQDB, err := NewMemQDB(backupPath)
	if err != nil {
		return nil, err
	}
	var shardsCfg atomic.Pointer[config.DatatransferConnections]
	if err := config.LoadStartupShardDataCfg(config.CoordinatorConfig().ShardDataCfg, &shardsCfg); err != nil {
		return nil, err
	}
	return &MemPgQDB{
		MemQDB:      memQDB,
		stateKeeper: NewPgQDB(&shardsCfg),
	}, nil
}

func RestoreMemPgQDB(backupPath string) (*MemPgQDB, error) {
	qdb, err := NewMemPgQDB(backupPath)
	if err != nil {
		return nil, err
	}
	if backupPath == "" {
		return qdb, nil
	}
	if _, err := os.Stat(backupPath); err != nil {
		spqrlog.Zero.Info().Err(err).Msg("mempgqdb backup file not exists. Creating new one")
		f, err := os.Create(backupPath)
		if err != nil {
			return nil, err
		}
		defer func(file *os.File) {
			err := file.Close()
			if err != nil {
				spqrlog.Zero.Debug().Err(err).Msg("failed to close file")
			}
		}(f)
		return qdb, nil
	}
	data, err := os.ReadFile(backupPath)
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(data, qdb)

	for kr, locked := range qdb.State.Freq {
		if locked {
			qdb.State.Locks[kr].Lock()
		}
	}

	if err != nil {
		return nil, err
	}
	return qdb, nil
}

// AcquireTxOwnership implements [DCStateKeeper].
func (q *MemPgQDB) AcquireTxOwnership(ctx context.Context, txid string, create bool, lock bool) (bool, error) {
	return q.stateKeeper.AcquireTxOwnership(ctx, txid, create, lock)
}

// ChangeTxStatus implements [DCStateKeeper].
func (q *MemPgQDB) ChangeTxStatus(ctx context.Context, txid string, state, curExpectedState TwoPhaseTxState) error {
	return q.stateKeeper.ChangeTxStatus(ctx, txid, state, curExpectedState)
}

// RecordTwoPhaseMembers implements [DCStateKeeper].
func (q *MemPgQDB) RecordTwoPhaseMembers(ctx context.Context, txid string, shards []string) error {
	return q.stateKeeper.RecordTwoPhaseMembers(ctx, txid, shards)
}

// ReleaseTxOwnership implements [DCStateKeeper].
func (q *MemPgQDB) ReleaseTxOwnership(ctx context.Context, txid string) error {
	return q.stateKeeper.ReleaseTxOwnership(ctx, txid)
}

// TXCohortShards implements [DCStateKeeper].
func (q *MemPgQDB) TXCohortShards(ctx context.Context, txid string) ([]string, error) {
	return q.stateKeeper.TXCohortShards(ctx, txid)
}

// TXStatus implements [DCStateKeeper].
func (q *MemPgQDB) TXStatus(ctx context.Context, txid string) (TwoPhaseTxState, error) {
	return q.stateKeeper.TXStatus(ctx, txid)
}

func (q *MemPgQDB) ListTXNames(ctx context.Context) ([]string, error) {
	return q.stateKeeper.ListTXNames(ctx)
}

func (q *MemPgQDB) GetTXs(ctx context.Context) (map[string]*TwoPCInfo, error) {
	return q.stateKeeper.GetTXs(ctx)
}

// TXInfo implements [DCStateKeeper].
func (q *MemPgQDB) TXInfo(ctx context.Context, gid string) (TwoPCInfo, error) {
	return q.stateKeeper.TXInfo(ctx, gid)
}

// TXInfos implements [DCStateKeeper].
func (q *MemPgQDB) TXInfos(ctx context.Context) ([]TwoPCInfo, error) {
	return q.stateKeeper.TXInfos(ctx)
}

func (q *MemPgQDB) SetTxMetaStorage(_ context.Context, storage []string) error {
	return q.stateKeeper.SetTxMetaStorage(storage)
}

func (q *MemPgQDB) GetTxMetaStorage(_ context.Context) ([]string, error) {
	return q.stateKeeper.GetTxMetaStorage(), nil
}

func (q *MemPgQDB) RemoveTXData(ctx context.Context, txid string) (bool, error) {
	return q.stateKeeper.RemoveTXData(ctx, txid)
}

func (q *MemPgQDB) ClearTxStatuses(ctx context.Context, crazyDrop bool, gids []string) ([]string, error) {
	return q.stateKeeper.ClearTxStatuses(ctx, crazyDrop, gids)
}
