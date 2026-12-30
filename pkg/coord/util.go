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
			if err := UpdateKeyRangeMetaOnShards(ctx, DeleteKeyRanges("", gossipRequest.DropKeyRange.Id...)); err != nil {
				return err
			}
		}
	}
	return nil
}

type ShardMetaOp struct {
	shardId string
	op      func(ctx context.Context, tx pgx.Tx) error
}

// DeleteKeyRanges returns an op deleting the given key ranges on every shard it runs on.
func DeleteKeyRanges(shardId string, ids ...string) ShardMetaOp {
	return ShardMetaOp{
		shardId: shardId,
		op: func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, datatransfers.DeleteKeyRangesMeta, ids)
			return err
		},
	}
}

// InsertKeyRanges returns an op inserting the given key ranges on every shard it runs on.
func InsertKeyRanges(shardId string, ids ...string) ShardMetaOp {
	return ShardMetaOp{
		shardId: shardId,
		op: func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, datatransfers.InsertKeyRangesMeta, ids)
			return err
		},
	}
}

func UpdateKeyRangeMetaOnShards(ctx context.Context, ops ...ShardMetaOp) error {
	if !config.CoordinatorConfig().UseSPQRGuard {
		return nil
	}

	conns := config.ShardsDataConfig()

	grouppedByShard := map[string][]ShardMetaOp{}
	for _, op := range ops {
		grouppedByShard[op.shardId] = append(grouppedByShard[op.shardId], op)
		if op.shardId == "" {
			continue
		}

		_, ok := conns.ShardsData[op.shardId]
		if !ok {
			return spqrerror.New(spqrerror.SPQR_METADATA_CORRUPTION, fmt.Sprintf("could not update key range on shard: shard \"%s\" does not exist in shard data config", op.shardId))
		}
	}

	errs := make([]string, 0)
	for shardId, shardData := range conns.ShardsData {
		if err := func(shardId string) error {
			shardOps := append(grouppedByShard[""], grouppedByShard[shardId]...)
			if len(shardOps) == 0 {
				return nil
			}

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

			for _, op := range shardOps {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := op.op(ctx, tx); err != nil {
					return err
				}
			}

			return tx.Commit(ctx)
		}(shardId); err != nil {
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
