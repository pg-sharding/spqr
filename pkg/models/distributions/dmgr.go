package distributions

import (
	"context"

	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type DistributionMgr interface {
	//meta:passthrough
	ListDistributions(ctx context.Context) ([]*Distribution, error)
	CreateDistribution(ctx context.Context, ds *Distribution) ([]qdb.QdbStatement, error)
	//meta:write
	DropDistribution(ctx context.Context, id string) error
	//meta:passthrough
	GetDistribution(ctx context.Context, id string) (*Distribution, error)

	//meta:passthrough
	GetRelationDistribution(ctx context.Context, relationFQN *rfqn.RelationFQN) (*Distribution, error)

	//meta:write
	AlterDistributionAttach(ctx context.Context, id string, rels []*DistributedRelation) error
	//meta:write
	AlterDistributionDetach(ctx context.Context, id string, relationFQN *rfqn.RelationFQN) error
	//meta:write
	AlterDistributedRelation(ctx context.Context, id string, rel *DistributedRelation) error
	//meta:write
	AlterDistributedRelationSchema(ctx context.Context, id string, relationFQN *rfqn.RelationFQN, schemaName string) error
	//meta:write
	AlterDistributedRelationDistributionKey(ctx context.Context, id string, relationFQN *rfqn.RelationFQN, distributionKey []DistributionKeyEntry) error

	//meta:write
	CreateUniqueIndex(ctx context.Context, dsID string, idx *UniqueIndex) error
	//meta:write
	DropUniqueIndex(ctx context.Context, idxID string) error
	//meta:passthrough
	ListUniqueIndexes(ctx context.Context) (map[string]*UniqueIndex, error)
	//meta:passthrough
	ListDistributionIndexes(ctx context.Context, dsID string) (map[string]*UniqueIndex, error)
	//meta:passthrough
	ListRelationIndexes(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*UniqueIndex, error)
}
