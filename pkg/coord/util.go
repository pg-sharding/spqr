package coord

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/datatransfers"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	mtran "github.com/pg-sharding/spqr/pkg/models/transaction"
	proto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/qdb"
)

func UpdateKeyRangeMeta(ctx context.Context, gossipRequests []*proto.MetaTransactionGossipCommand) error {
	if !config.CoordinatorConfig().UseSPQRGuard {
		return nil
	}

	for _, gossipRequest := range gossipRequests {
		reqType, _ := mtran.GetGossipRequestType(gossipRequest)
		switch reqType {
		case mtran.GRDropKeyRange:
			if err := UpdateKeyRangeMetaOnShards(ctx, "", DeleteKeyRanges(gossipRequest.DropKeyRange.Id...)); err != nil {
				return err
			}
		}
	}
	return nil
}

// ShardMetaOp applies a piece of spqrguard metadata to a single shard
// inside an open transaction. shardID is the shard currently being processed,
// so ops can skip themselves on foreign shards.
type ShardMetaOp func(ctx context.Context, shardID string, tx pgx.Tx) error

// DeleteKeyRanges returns an op deleting the given key ranges on every shard it runs on.
func DeleteKeyRanges(ids ...string) ShardMetaOp {
	return func(ctx context.Context, _ string, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, datatransfers.DeleteKeyRangesMeta, ids)
		return err
	}
}

// InsertKeyRanges returns an op inserting the given key ranges on every shard it runs on.
func InsertKeyRanges(ids ...string) ShardMetaOp {
	return func(ctx context.Context, _ string, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, datatransfers.InsertKeyRangesMeta, ids)
		return err
	}
}

// OnlyOn restricts an op to a single shard, making it a no-op on any other shard.
func OnlyOn(shardID string, op ShardMetaOp) ShardMetaOp {
	return func(ctx context.Context, currentShardID string, tx pgx.Tx) error {
		if currentShardID != shardID {
			return nil
		}
		return op(ctx, currentShardID, tx)
	}
}

// UpdateKeyRangeMetaOnShards applies the given ops on the shard with id shardId,
// or on every shard when shardId is empty. All ops for one shard run in a single
// transaction, so a failure rolls the whole shard back.
func UpdateKeyRangeMetaOnShards(ctx context.Context, shardId string, ops ...ShardMetaOp) error {
	if !config.CoordinatorConfig().UseSPQRGuard {
		return nil
	}

	conns := config.ShardsDataConfig()

	shardDataArr := make([]*config.ShardConnect, 0)
	shardIDArr := make([]string, 0)
	if shardId != "" {
		shardData, ok := conns.ShardsData[shardId]
		if !ok {
			return spqrerror.New(spqrerror.SPQR_METADATA_CORRUPTION, fmt.Sprintf("could not update key range on shard: shard \"%s\" does not exist in shard data config", shardId))
		}
		shardDataArr = append(shardDataArr, shardData)
		shardIDArr = append(shardIDArr, shardId)
	} else {
		for shardID, shardData := range conns.ShardsData {
			shardDataArr = append(shardDataArr, shardData)
			shardIDArr = append(shardIDArr, shardID)
		}
	}
	errs := make([]string, 0)
	for i, shardData := range shardDataArr {
		if err := func() error {
			conn, err := datatransfers.GetMasterConnection(ctx, shardData, "key_range_meta_update")
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}

			defer func() {
				_ = tx.Rollback(ctx)
			}()

			for _, op := range ops {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := op(ctx, shardIDArr[i], tx); err != nil {
					return err
				}
			}

			return tx.Commit(ctx)
		}(); err != nil {
			errs = append(errs, err.Error())
		}
	}

	if len(errs) > 0 {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to update key range metadata on shard: %s", strings.Join(errs, "; "))
	}
	return nil
}

func GetNewKeyRangeId(ctx context.Context, db qdb.QDB) string {
	id := uuid.NewString()
	_, err := db.GetKeyRange(ctx, id)
	for err == nil {
		id = uuid.NewString()
		_, err = db.GetKeyRange(ctx, id)
	}
	return id
}
