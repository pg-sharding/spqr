package sequences

import (
	"context"

	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type SequenceMgr interface {
	//meta:passthrough
	ListSequences(ctx context.Context) ([]string, error)
	//meta:passthrough
	ListRelationSequences(ctx context.Context, rel *rfqn.RelationFQN) (map[string]string, error)
	//meta:passthrough
	GetSequenceRelations(ctx context.Context, seqName string) ([]*rfqn.RelationFQN, error)
	NextRange(ctx context.Context, seqName string, rangeSize uint64) (*qdb.SequenceIdRange, error)
	//meta:passthrough
	CurrVal(ctx context.Context, seqName string) (int64, error)
	AlterSequenceDetachRelation(ctx context.Context, rel *rfqn.RelationFQN) error

	DropSequence(ctx context.Context, name string, force bool) error
}
