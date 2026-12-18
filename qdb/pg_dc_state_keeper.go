package qdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spaolacci/murmur3"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
)

// Table declaration
// CREATE TYPE tx_status AS ENUM ('planned', 'committing', 'committed', 'rejected');
// CREATE TABLE spqr_metadata.spqr_tx_status (
//     id TEXT PRIMARY KEY,
//     members TEXT[],
//     status tx_status,
//     created_at TIMESTAMPTZ,
//     updated_at TIMESTAMPTZ
// );

const (
	pgStatePlanned    = "planned"
	pgStateCommitting = "committing"
	pgStateCommitted  = "committed"
	pgStateRejected   = "rejected"
)

type PgDCStateKeeper struct {
	mu sync.RWMutex

	shards  *atomic.Pointer[config.DatatransferConnections]
	storage []string
	pooler  map[string]*pgxpool.Pool
	locks   map[string]any
	conns   *sync.Map
}

func (q *PgDCStateKeeper) getShardMasterConn(ctx context.Context, shard *config.ShardConnect) (*pgxpool.Conn, error) {
	errs := make([]string, 0)
	for _, dsn := range shard.GetConnStrings() {
		conn, err := q.getHostConn(ctx, dsn)
		if err != nil {
			errs = append(errs, fmt.Sprintf("\"%s\": %s", dsn, err))
			continue
		}
		var isMaster bool
		row := conn.QueryRow(ctx, "SELECT NOT pg_is_in_recovery() as is_master;")
		if err = row.Scan(&isMaster); err != nil {
			return nil, err
		}
		if isMaster {
			return conn, nil
		}
	}
	return nil, fmt.Errorf("unable to find master: %s", strings.Join(errs, ", "))
}

func (q *PgDCStateKeeper) getHostConn(ctx context.Context, dsn string) (*pgxpool.Conn, error) {
	var pool *pgxpool.Pool
	ok := false
	if pool, ok = q.pooler[dsn]; !ok {
		var err error
		pool, err = pgxpool.New(context.Background(), dsn)
		if err != nil {
			return nil, err
		}
	}
	return pool.Acquire(ctx)
}

func (q *PgDCStateKeeper) getStorageShardConnect() (*config.ShardConnect, error) {
	if len(q.storage) == 0 {
		return nil, fmt.Errorf("could not lock transaction on shard: no shards found")
	}
	if cfg, ok := q.shards.Load().ShardsData[q.storage[0]]; ok {
		return cfg, nil
	} else {
		return nil, fmt.Errorf("shard \"%s\" not found in config", q.storage[0])
	}
}

func (q *PgDCStateKeeper) getTx(ctx context.Context, txid string) (*pgx.Tx, error) {
	conn, err := q.getConn(ctx, txid)
	if err != nil {
		return nil, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, "SELECT id FROM spqr_metadata.spqr_tx_status WHERE id = $1 FOR UPDATE", txid)
	if err != nil {
		return nil, err
	}
	return &tx, nil
}

func (q *PgDCStateKeeper) getConn(ctx context.Context, txid string) (*pgxpool.Conn, error) {
	if txid != "" {
		if connRaw, ok := q.conns.Load(txid); ok {
			conn, ok := connRaw.(*pgxpool.Conn)
			if !ok {
				return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "unexpected value in PgDCStateKeeper.conns: %#v", connRaw)
			}
			if err := conn.Ping(ctx); err == nil {
				return conn, nil
			}
		}
	}
	shardCfg, err := q.getStorageShardConnect()
	if err != nil {
		return nil, err
	}
	conn, err := q.getShardMasterConn(ctx, shardCfg)
	if err != nil {
		return nil, err
	}
	q.conns.Store(txid, conn)
	return conn, nil
}

// releaseConn releases connection back into its pool
func (q *PgDCStateKeeper) releaseConn(txid string) {
	if connRaw, ok := q.conns.Load(txid); ok {
		if conn, ok := connRaw.(*pgxpool.Conn); ok {
			conn.Release()
		}
	}

	q.conns.Delete(txid)
}

// AcquireTxOwnership implements [DCStateKeeper].
func (q *PgDCStateKeeper) AcquireTxOwnership(ctx context.Context, txid string, create bool, lock bool) (bool, error) {
	spqrlog.Zero.Debug().Str("gid", txid).Msg("pg dc state keeper: acquire tx ownership")
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, ok := q.locks[txid]; ok {
		return false, nil
	}

	q.locks[txid] = true

	conn, err := q.getConn(ctx, txid)
	if err != nil {
		return false, err
	}
	if config.RouterConfig().AdvisoryLockTwoPhaseTx {
		// Acquire advisory lock in postgres
		hasher := murmur3.New64()
		if _, err := hasher.Write([]byte(txid)); err != nil {
			delete(q.locks, txid)
			q.releaseConn(txid)
			return false, err
		}
		if lock {
			if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", int64(hasher.Sum64())); err != nil {
				delete(q.locks, txid)
				q.releaseConn(txid)
				return false, err
			}
		} else {
			row := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", int64(hasher.Sum64()))
			acquired := false
			if err = row.Scan(&acquired); err != nil || !acquired {
				delete(q.locks, txid)
				q.releaseConn(txid)
				return false, err
			}
		}
	}

	row := conn.QueryRow(ctx, "SELECT id FROM spqr_metadata.spqr_tx_status WHERE id = $1", txid)
	if err := row.Scan(nil); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	} else if err == pgx.ErrNoRows {
		if !create {
			delete(q.locks, txid)
			q.releaseConn(txid)
			return false, nil
		}
		return true, nil
	}

	return true, nil
}

// ChangeTxStatus implements [DCStateKeeper].
func (q *PgDCStateKeeper) ChangeTxStatus(ctx context.Context, txid string, state TwoPhaseTxState, curExpectedState TwoPhaseTxState) error {
	spqrlog.Zero.Debug().Str("gid", txid).Str("state", string(state)).Msg("pg dc state keeper: change tx state")
	tx, err := q.getTx(ctx, txid)
	if err != nil {
		return err
	}
	defer func() { _ = (*tx).Rollback(ctx) }()
	curState, err := q.getTxStatusInner(ctx, txid, tx)
	if err != nil {
		return err
	}
	if curState != curExpectedState {
		return spqrerror.Newf(spqrerror.SPQR_TWO_PHASE_ERROR, "unexpected 2pc tx status for update: %s, expected %s", curState, curExpectedState)
	}
	pgState := ""
	switch state {
	case TwoPhaseInitState:
		pgState = pgStatePlanned
	case TwoPhaseP1:
		pgState = pgStateCommitting
	case TwoPhaseP2:
		pgState = pgStateCommitted
	case TwoPhaseP2Rejected:
		pgState = pgStateRejected
	default:
		return fmt.Errorf("unknown tx state value \"%s\"", state)
	}
	_, err = (*tx).Exec(ctx, "UPDATE spqr_metadata.spqr_tx_status SET status=$1, updated_at=now() WHERE id = $2", pgState, txid)
	if err != nil {
		return err
	}
	return (*tx).Commit(ctx)
}

// RecordTwoPhaseMembers implements [DCStateKeeper].
func (q *PgDCStateKeeper) RecordTwoPhaseMembers(ctx context.Context, txid string, shards []string) error {
	spqrlog.Zero.Debug().Str("gid", txid).Strs("shards", shards).Msg("pg dc state keeper: record tx members")
	tx, err := q.getTx(ctx, txid)
	defer func() { _ = (*tx).Rollback(ctx) }()
	if err != nil {
		return err
	}
	row := (*tx).QueryRow(ctx, "SELECT count(*) FROM spqr_metadata.spqr_tx_status WHERE id = $1", txid)
	count := 0
	if err = row.Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		_, err = (*tx).Exec(ctx, "UPDATE spqr_metadata.spqr_tx_status SET members=$1, updated_at=now() WHERE id = $2", shards, txid)
	} else {
		_, err = (*tx).Exec(ctx, "INSERT INTO spqr_metadata.spqr_tx_status (id, members, status, created_at, updated_at) VALUES ($1, $2, $3, now(), now())", txid, shards, pgStatePlanned)
	}
	if err != nil {
		return err
	}
	return (*tx).Commit(ctx)
}

// ReleaseTxOwnership implements [DCStateKeeper].
func (q *PgDCStateKeeper) ReleaseTxOwnership(ctx context.Context, txid string) error {
	spqrlog.Zero.Debug().Str("gid", txid).Msg("pg dc state keeper: release tx ownership")
	q.mu.Lock()
	defer q.mu.Unlock()

	delete(q.locks, txid)
	if config.RouterConfig().AdvisoryLockTwoPhaseTx {
		conn, err := q.getConn(ctx, txid)
		if err != nil {
			return err
		}
		hasher := murmur3.New64()
		if _, err := hasher.Write([]byte(txid)); err != nil {
			return err
		}
		if _, err = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", int64(hasher.Sum64())); err != nil {
			return err
		}
		q.releaseConn(txid)
	}
	return nil
}

// TXCohortShards implements [DCStateKeeper].
func (q *PgDCStateKeeper) TXCohortShards(ctx context.Context, txid string) ([]string, error) {
	spqrlog.Zero.Debug().Str("gid", txid).Msg("pg dc state keeper: get tx cohort shards")
	tx, err := q.getTx(ctx, txid)
	defer func() { _ = (*tx).Rollback(ctx) }()
	if err != nil {
		return nil, err
	}
	row := (*tx).QueryRow(ctx, "SELECT members FROM spqr_metadata.spqr_tx_status WHERE id = $1", txid)
	var members []string
	if err := row.Scan(&members); err != nil {
		return nil, err
	}
	return members, nil
}

// TXStatus implements [DCStateKeeper].
func (q *PgDCStateKeeper) TXStatus(ctx context.Context, txid string) (TwoPhaseTxState, error) {
	spqrlog.Zero.Debug().Str("gid", txid).Msg("pg dc state keeper: get tx status")
	tx, err := q.getTx(ctx, txid)
	defer func() { _ = (*tx).Rollback(ctx) }()
	if err != nil {
		return "", err
	}
	return q.getTxStatusInner(ctx, txid, tx)
}

func (q *PgDCStateKeeper) getTxStatusInner(ctx context.Context, txid string, tx *pgx.Tx) (TwoPhaseTxState, error) {
	row := (*tx).QueryRow(ctx, "SELECT status FROM spqr_metadata.spqr_tx_status WHERE id = $1 FOR UPDATE", txid)
	status := ""
	if err := row.Scan(&status); err != nil {
		return "", err
	}
	return TwoPhaseTXStateFromString(status)
}

func (q *PgDCStateKeeper) ListTXNames(ctx context.Context) ([]string, error) {
	conn, err := q.getConn(ctx, "")
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, "SELECT id FROM spqr_metadata.spqr_tx_status")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		id := ""
		if err := row.Scan(&id); err != nil {
			return "", err
		}
		return id, nil
	})
}

func (q *PgDCStateKeeper) GetTXs(ctx context.Context) (map[string]*TwoPCInfo, error) {
	conn, err := q.getConn(ctx, "")
	if err != nil {
		return nil, err
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	_, err = tx.Exec(ctx, "LOCK TABLE spqr_metadata.spqr_tx_status IN ACCESS EXCLUSIVE MODE")
	if err != nil {
		return nil, err
	}

	rows, err := tx.Query(ctx, "SELECT id, status, members, updated_at FROM spqr_metadata.spqr_tx_status")
	if err != nil {
		return nil, err
	}
	txInfoSlice, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*TwoPCInfo, error) {
		info := &TwoPCInfo{
			ShardsIDs: []string{},
		}
		status := ""
		if err := row.Scan(&info.Gid, &status, &info.ShardsIDs, &info.UpdatedAt); err != nil {
			return nil, err
		}
		state, err := TwoPhaseTXStateFromString(status)
		if err != nil {
			return nil, err
		}
		info.State = state
		return info, nil
	})
	if err != nil {
		return nil, err
	}
	txInfo := map[string]*TwoPCInfo{}
	for _, tx := range txInfoSlice {
		txInfo[tx.Gid] = tx
	}
	return txInfo, tx.Commit(ctx)
}

// TXInfo implements [DCStateKeeper].
func (q *PgDCStateKeeper) TXInfo(ctx context.Context, gid string) (TwoPCInfo, error) {
	conn, err := q.getConn(ctx, "")
	if err != nil {
		return TwoPCInfo{}, err
	}
	row := conn.QueryRow(ctx, "SELECT id, status, members, updated_at FROM spqr_metadata.spqr_tx_status WHERE id = $1", gid)
	info := &TwoPCInfo{
		ShardsIDs: []string{},
	}
	status := ""
	if err = row.Scan(&info.Gid, &status, &info.ShardsIDs, &info.UpdatedAt); err != nil {
		return TwoPCInfo{}, err
	}
	state, err := TwoPhaseTXStateFromString(status)
	if err != nil {
		return TwoPCInfo{}, err
	}
	info.State = state
	return *info, nil
}

// TXInfos implements [DCStateKeeper].
func (q *PgDCStateKeeper) TXInfos(ctx context.Context) ([]TwoPCInfo, error) {
	conn, err := q.getConn(ctx, "")
	if err != nil {
		return nil, err
	}

	rows, err := conn.Query(ctx, "SELECT id, status, members, updated_at FROM spqr_metadata.spqr_tx_status")
	if err != nil {
		return nil, err
	}
	txInfoSlice, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (TwoPCInfo, error) {
		info := TwoPCInfo{
			ShardsIDs: []string{},
		}
		status := ""
		if err := row.Scan(&info.Gid, &status, &info.ShardsIDs, &info.UpdatedAt); err != nil {
			return TwoPCInfo{}, err
		}
		state, err := TwoPhaseTXStateFromString(status)
		if err != nil {
			return TwoPCInfo{}, err
		}
		info.State = state
		return info, nil
	})
	if err != nil {
		return nil, err
	}
	return txInfoSlice, nil
}

func (q *PgDCStateKeeper) GetTxMetaStorage() []string {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.storage
}

func (q *PgDCStateKeeper) SetTxMetaStorage(storage []string) error {
	spqrlog.Zero.Debug().Strs("storage", storage).Msg("pg_dcs_keeper: set tx meta storage")
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.storage) > 0 {
		return fmt.Errorf("could not set two-phase tx meta storage twice")
	}
	q.storage = storage
	return nil
}

func (q *PgDCStateKeeper) RemoveTXData(ctx context.Context, txid string) (bool, error) {
	tx, err := q.getTx(ctx, txid)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = (*tx).Rollback(ctx)
	}()
	tag, err := (*tx).Exec(ctx, "DELETE FROM spqr_metadata.spqr_tx_status WHERE id = $1", txid)
	if err != nil {
		return false, err
	}
	if err := (*tx).Commit(ctx); err != nil {
		return false, err
	}
	return tag.RowsAffected() != 0, nil
}

func (q *PgDCStateKeeper) ClearTxStatuses(ctx context.Context, crazyDrop bool, gids []string) ([]string, error) {
	conn, err := q.getConn(ctx, "")
	if err != nil {
		return nil, err
	}

	query := "DELETE FROM spqr_metadata.spqr_tx_status"
	var args []any
	if len(gids) > 0 {
		query += " WHERE id = ANY($1::text[])"
		args = append(args, gids)
		if !crazyDrop {
			query += " AND status IN ($2, $3)"
			args = append(args, pgStateCommitted, pgStateRejected)
		}
	} else if !crazyDrop {
		query += " WHERE status IN ($1, $2)"
		args = append(args, pgStateCommitted, pgStateRejected)
	}
	rows, err := conn.Query(ctx, query+" RETURNING id", args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func NewPgQDB(shards *atomic.Pointer[config.DatatransferConnections]) *PgDCStateKeeper {
	return &PgDCStateKeeper{
		mu:     sync.RWMutex{},
		shards: shards,
		pooler: make(map[string]*pgxpool.Pool),
		locks:  map[string]any{},
		conns:  &sync.Map{},
	}
}

var _ DCStateKeeper = &PgDCStateKeeper{}
