package sequences

import (
	"context"

	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type SequenceMgr interface {
	//meta:read
	ListSequences(ctx context.Context) ([]string, error)
	//meta:read
	ListRelationSequences(ctx context.Context, rel *rfqn.RelationFQN) (map[string]string, error)
	//meta:read
	GetSequenceRelations(ctx context.Context, seqName string) ([]*rfqn.RelationFQN, error)
	NextRange(ctx context.Context, seqName string, rangeSize uint64) (*qdb.SequenceIdRange, error)
	//meta:read
	CurrVal(ctx context.Context, seqName string) (int64, error)
	//meta:write
	AlterSequenceDetachRelation(ctx context.Context, rel *rfqn.RelationFQN) error

	//meta:write
	DropSequence(ctx context.Context, name string, force bool) error
}
