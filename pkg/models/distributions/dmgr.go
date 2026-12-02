package distributions

import (
	"context"

	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type DistributionMgr interface {
	ListDistributions(ctx context.Context) ([]*Distribution, error)
	//meta:write
	CreateDistribution(ctx context.Context, ds *Distribution) ([]qdb.QdbStatement, error)
	//meta:write
	DropDistribution(ctx context.Context, id string) error
	GetDistribution(ctx context.Context, id string) (*Distribution, error)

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
	ListUniqueIndexes(ctx context.Context) (map[string]*UniqueIndex, error)
	ListDistributionIndexes(ctx context.Context, dsID string) (map[string]*UniqueIndex, error)
	ListRelationIndexes(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*UniqueIndex, error)
}
