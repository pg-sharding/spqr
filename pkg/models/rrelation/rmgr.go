package rrelation

import (
	"context"

	"github.com/pg-sharding/spqr/router/rfqn"
)

type ReferenceRelationMgr interface {
	//meta:passthrough
	ListReferenceRelations(ctx context.Context) ([]*ReferenceRelation, error)
	//meta:write
	CreateReferenceRelation(ctx context.Context, r *ReferenceRelation, e []*AutoIncrementEntry) error
	//meta:passthrough
	GetReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) (*ReferenceRelation, error)
	//meta:write
	DropReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) error

	/* Method for managing routers metadata */
	//meta:write
	AlterReferenceRelationStorage(ctx context.Context, relationFQN *rfqn.RelationFQN, shs []string) error

	/* Method for cluster-wide reference relation data replication */
	SyncReferenceRelations(ctx context.Context, ids []*rfqn.RelationFQN, destShard string) error
	AlterReferenceRelationStorageAdvanced(ctx context.Context, relationFQN *rfqn.RelationFQN, shs []string) error
}
