package kr

import (
	"context"

	"github.com/pg-sharding/spqr/pkg/icp"
	"github.com/pg-sharding/spqr/pkg/models/tasks"
	"github.com/pg-sharding/spqr/qdb"
)

type SplitKeyRange struct {
	Bound      [][]byte // KeyRangeBound raw
	SourceID   string
	KeyRangeID string
	SplitLeft  bool
}

type MoveKeyRange struct {
	ShardID    string
	KeyRangeID string
	MetaOnly   bool
}

type UniteKeyRange struct {
	BaseKeyRangeID      string
	AppendageKeyRangeID string
}

type BatchMoveKeyRange struct {
	TaskGroupID string // if empty, will be a random uuid. Otherwise user-input
	KeyRangeID  string // KeyRangeId is the source key range id
	ShardID     string // ShardId is the destination shard id
	Limit       int64  /* Limit is kr.RedistributeKeyLimit value specifying the number of keys to transfer.
	Can be either negative, in which case the whole key range will be moved,
	or non-negative, where circa specified amount of keys will be moved. */
	BatchSize      int    // BatchSize is the amount of keys to be transferred in every transaction.
	DestKeyRangeID string /* DestKeyRangeID is the destination key range id.
	If the whole key range is being moved, it's still renamed. */

	Type tasks.SplitType // Type is the tasks.SplitType value specifying if leftmost or rightmost portion of the key range will be moved
}

type RedistributeKeyRange struct {
	TaskGroupID string // optional id.
	KeyRangeID  string // KeyRangeID is the source key range id
	ShardID     string // ShardId is the destination shard id
	BatchSize   int    // BatchSize is the amount of keys to be transferred in every transaction.
	Check       bool   // if Check is set, we perform a pre-run check for the ability to redistribute
	Apply       bool   // if Apply is not set, command will be a dry-run
	NoWait      bool   // do we wait for redistribute completion?
}

type RebalanceDistribution struct {
	DistributionID string
	DataRange      *CustomDataTypeRange
	Shards         []string
	DryRun         bool
}

type DataMoveUnit struct {
	LowerBound       KeyRangeBound
	UpperBound       KeyRangeBound
	SourceShard      string
	DestinationShard string
}

type RebalanceDistribuitonReply struct {
	Moves []DataMoveUnit
}

type KeyRangeMgr interface {
	//meta:read
	GetKeyRange(ctx context.Context, krid string) (*KeyRange, error)
	//meta:read
	ListKeyRanges(ctx context.Context, distribution string) ([]*KeyRange, error)
	//meta:read
	ListAllKeyRanges(ctx context.Context) ([]*KeyRange, error)
	//meta:read
	ListKeyRangeLocks(ctx context.Context) ([]string, error)
	CreateKeyRange(ctx context.Context, kr *KeyRange) ([]qdb.QdbStatement, error)
	UpdateKeyRange(ctx context.Context, kr *KeyRange) ([]qdb.QdbStatement, error)
	LockKeyRange(ctx context.Context, krid string) (*KeyRange, error)
	UnlockKeyRange(ctx context.Context, krid string) error
	Split(ctx context.Context, split *SplitKeyRange) error
	Unite(ctx context.Context, unite *UniteKeyRange) error
	Move(ctx context.Context, move *MoveKeyRange, ch icp.ICPContextHolder) error
	DropKeyRange(ctx context.Context, krid string) ([]qdb.QdbStatement, error)
	DropKeyRangeAll(ctx context.Context) error
	BatchMoveKeyRange(ctx context.Context, req *BatchMoveKeyRange, issuer *tasks.MoveTaskGroupIssuer, ch icp.ICPContextHolder) error
	RedistributeKeyRange(ctx context.Context, req *RedistributeKeyRange, ch icp.ICPContextHolder) error
	RebalanceDistribution(ctx context.Context, req *RebalanceDistribution) (*RebalanceDistribuitonReply, error)
	//meta:write
	RenameKeyRange(ctx context.Context, krid, kridNew string) error
}
