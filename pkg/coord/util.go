package coord

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/datatransfers"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/qdb"
)

type KeyRangeMetaUpdater interface {
	Create(ctx context.Context, shardID, krID string) error
	Drop(ctx context.Context, shardID, krID string) error
}

type shardKeyRangeMetaUpdater struct{}

func (shardKeyRangeMetaUpdater) Create(ctx context.Context, shardID, krID string) error {
	return updateKeyRangeMetaOnShard(ctx, shardID, datatransfers.InsertKeyRangeMeta, krID)
}

func (shardKeyRangeMetaUpdater) Drop(ctx context.Context, shardID, krID string) error {
	return updateKeyRangeMetaOnShard(ctx, shardID, datatransfers.DeleteKeyRangeMeta, krID)
}

type NoopKeyRangeMetaUpdater struct{}

func (NoopKeyRangeMetaUpdater) Create(context.Context, string, string) error { return nil }
func (NoopKeyRangeMetaUpdater) Drop(context.Context, string, string) error   { return nil }

func updateKeyRangeMetaOnShard(ctx context.Context, shardId string, query string, args ...any) error {
	if !config.CoordinatorConfig().UseSPQRGuard {
		return nil
	}
	conns := config.ShardsDataConfig()

	shardDataArr := make([]*config.ShardConnect, 0)
	if shardId != "" {
		shardData, ok := conns.ShardsData[shardId]
		if !ok {
			return spqrerror.New(spqrerror.SPQR_METADATA_CORRUPTION, fmt.Sprintf("could not update key range on shard: shard \"%s\" does not exist in shard data config", shardId))
		}
		shardDataArr = append(shardDataArr, shardData)
	} else {
		for _, shardData := range conns.ShardsData {
			shardDataArr = append(shardDataArr, shardData)
		}
	}
	errs := make([]string, 0)
	for _, shardData := range shardDataArr {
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

			if _, err := tx.Exec(ctx, query, args...); err != nil {
				return err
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
