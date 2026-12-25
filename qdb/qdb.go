package qdb

import (
	"context"
	"fmt"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type ShardingSchemaKeeper interface {
	// RecordKeyRangeMove persists start of key range movement in distributed storage
	RecordKeyRangeMove(ctx context.Context, m *MoveKeyRange) error
	// ListKeyRangeMoves lists all key-range moves that are in progress
	ListKeyRangeMoves(ctx context.Context) ([]*MoveKeyRange, error)
	// UpdateKeyRangeMoveStatus marks the key range move as complete
	UpdateKeyRangeMoveStatus(ctx context.Context, moveId string, s MoveKeyRangeStatus) error
	// DeleteKeyRangeMove removes information about key range moves
	DeleteKeyRangeMove(ctx context.Context, moveId string, force bool) error
}

type TopologyKeeper interface {
	// AddRouter adds a new router to the cluster
	AddRouter(ctx context.Context, r *Router) error
	// DeleteRouter removes the router from the cluster
	DeleteRouter(ctx context.Context, rID string) error
	// DeleteRouter removes all routers from the cluster
	DeleteRouterAll(ctx context.Context) error
	//ListRouters lists the routers of the cluster
	ListRouters(ctx context.Context) ([]*Router, error)
	// OpenRouter changes the state of the router to online, making it usable for query execution.
	OpenRouter(ctx context.Context, rID string) error
	// CloseRouter changes the state of the router to offline, making it unavailable for query execution.
	CloseRouter(ctx context.Context, rID string) error

	// Shards
	AddShard(ctx context.Context, shard *Shard) error
	ListShards(ctx context.Context) ([]*Shard, error)
	GetShard(ctx context.Context, shardID string) (*Shard, error)
	DropShard(ctx context.Context, shardID string) error
	AlterShard(ctx context.Context, newShard *Shard) error
}

// Keep track of the status of the two-phase data move transaction.
type TransferXactKeeper interface {
	RecordTransferTx(ctx context.Context, key string, info *DataTransferTransaction) error
	GetTransferTx(ctx context.Context, key string) (*DataTransferTransaction, error)
	RemoveTransferTx(ctx context.Context, key string) error
}

type TXManager interface {
	//batch execution
	ExecNoTransaction(ctx context.Context, operations []QdbStatement) error
	CommitTransaction(ctx context.Context, transaction *QdbTransaction) error
	BeginTransaction(ctx context.Context, transaction *QdbTransaction) error
}

type TaskStateKeeper interface {
	TryTaskGroupLock(ctx context.Context, tgId string, holder string) error
	CheckTaskGroupLocked(ctx context.Context, tgId string) (bool, error)
	DropTaskGroupLock(ctx context.Context, tgId string) error
	LockRedistributeTask(ctx context.Context, id string, holder string) error
	DropRedistributeTaskLock(ctx context.Context, id string) error
}

const (
	StopTaskGroup          = "cancel"
	StopTaskGroupImmediate = "cancel immediate"
)

// MigrationJournal stores migration names and their caller-supplied values.
type MigrationJournal interface {
	SetMigration(ctx context.Context, name, value string) error
	ResetMigration(ctx context.Context, name string) error
	//meta:read
	ListMigrations(ctx context.Context) (map[string]string, error)
}

// QDB is a generic interface used by both the coordinator and the router.
// The router uses a memory-based version of this interface to cache routing schema state
// while the coordinator uses etcd-based implementation to synchronize distributed state.
type QDB interface {
	// Migration journal
	SetMigration(ctx context.Context, name, value string) error
	ResetMigration(ctx context.Context, name string) error
	ListMigrations(ctx context.Context) (map[string]string, error)

	// Key ranges
	CreateKeyRange(ctx context.Context, keyRange *KeyRange) ([]QdbStatement, error)
	GetKeyRange(ctx context.Context, id string) (*KeyRange, error)
	UpdateKeyRange(ctx context.Context, keyRange *KeyRange) ([]QdbStatement, error)
	DropKeyRange(ctx context.Context, id string) ([]QdbStatement, error)
	DropKeyRangeAll(ctx context.Context) error
	ListKeyRanges(ctx context.Context, distribution string) ([]*KeyRange, error)
	ListAllKeyRanges(ctx context.Context) ([]*KeyRange, error)
	LockKeyRange(ctx context.Context, id string) (*KeyRange, error)
	LockKeyRangeOps(ctx context.Context, id string) (*KeyRange, error)
	UnlockKeyRangeOps(ctx context.Context, id string) error
	UnlockKeyRange(ctx context.Context, id string) error
	CheckLockedKeyRange(ctx context.Context, id string) (*KeyRange, error)
	ListLockedKeyRanges(ctx context.Context) ([]string, error)
	ShareKeyRange(id string) error
	RenameKeyRange(ctx context.Context, krId, ktIdNew string) error

	// Distribution management
	CreateDistribution(ctx context.Context, distr *Distribution) ([]QdbStatement, error)
	ListDistributions(ctx context.Context) ([]*Distribution, error)
	DropDistribution(ctx context.Context, id string) ([]QdbStatement, error)
	GetDistribution(ctx context.Context, id string) (*Distribution, error)
	CheckDistribution(ctx context.Context, id string) (bool, error)
	GetRelationDistribution(ctx context.Context, relation *rfqn.RelationFQN) (*Distribution, error)

	// Reference relations
	CreateReferenceRelation(ctx context.Context, r *ReferenceRelation) ([]QdbStatement, error)
	GetReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) (*ReferenceRelation, error)
	AlterReferenceRelationStorage(ctx context.Context, relationFQN *rfqn.RelationFQN, shs []string) error
	ListReferenceRelations(ctx context.Context) ([]*ReferenceRelation, error)
	DropReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) ([]QdbStatement, error)

	// Update distribution
	AlterDistributionAttach(ctx context.Context, id string, rels []*DistributedRelation) error
	AlterDistributionDetach(ctx context.Context, id string, relationFQN *rfqn.RelationFQN) ([]QdbStatement, error)
	AlterDistributedRelation(ctx context.Context, id string, rel *DistributedRelation) ([]QdbStatement, error)
	AlterDistributedRelationSchema(ctx context.Context, id string, relation *rfqn.RelationFQN, schemaName string) error
	AlterDistributedRelationDistributionKey(ctx context.Context, id string, relation *rfqn.RelationFQN, distributionKey []DistributionKeyEntry) error
	AlterReplicatedRelationSchema(ctx context.Context, dsID string, relation *rfqn.RelationFQN, schemaName string) error

	// Unique indexes
	CreateUniqueIndex(ctx context.Context, idx *UniqueIndex) error
	DropUniqueIndex(ctx context.Context, id string) error
	ListUniqueIndexes(ctx context.Context) (map[string]*UniqueIndex, error)
	ListRelationIndexes(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*UniqueIndex, error)

	// Task group
	ListTaskGroups(ctx context.Context) (map[string]*MoveTaskGroup, error)
	GetMoveTaskGroup(ctx context.Context, id string) (*MoveTaskGroup, error)
	WriteMoveTaskGroup(ctx context.Context, id string, group *MoveTaskGroup, totalKeys int64, moveTask *MoveTask) error
	GetMoveTaskGroupTotalKeys(ctx context.Context, id string) (int64, error)
	UpdateMoveTaskGroupTotalKeys(ctx context.Context, id string, totalKeys int64) error
	DropMoveTaskGroup(ctx context.Context, id string) error
	AddMoveTaskGroupStopFlag(ctx context.Context, id string, immediate bool) error
	/* XXX: stop move task kind? */
	CheckMoveTaskGroupStopFlag(ctx context.Context, id string) (bool, bool, error)
	WriteTaskGroupStatus(ctx context.Context, id string, status *TaskGroupStatus) error
	GetTaskGroupStatus(ctx context.Context, id string) (*TaskGroupStatus, error)
	GetAllTaskGroupStatuses(ctx context.Context) (map[string]*TaskGroupStatus, error)

	// MOVE tasks
	ListMoveTasks(ctx context.Context) (map[string]*MoveTask, error)
	GetMoveTask(ctx context.Context, id string) (*MoveTask, error)
	WriteMoveTask(ctx context.Context, task *MoveTask) error
	UpdateMoveTask(ctx context.Context, task *MoveTask) error
	DropMoveTask(ctx context.Context, id string) error
	GetMoveTaskByGroup(ctx context.Context, taskGroupId string) (*MoveTask, error)

	// Redistribute tasks
	ListRedistributeTasks(ctx context.Context) ([]*RedistributeTask, error)
	GetRedistributeTask(ctx context.Context, id string) (*RedistributeTask, error)
	CreateRedistributeTask(ctx context.Context, task *RedistributeTask) error
	UpdateRedistributeTask(ctx context.Context, task *RedistributeTask) error
	DropRedistributeTask(ctx context.Context, task *RedistributeTask) error
	GetRedistributeTaskTaskGroupId(ctx context.Context, redistributeTaskId string) (string, error)
	GetKeyRangeRedistributeTaskId(ctx context.Context, keyRangeId string) (string, error)

	// Balancer interaction
	GetBalancerTask(ctx context.Context) (*BalancerTask, error)
	WriteBalancerTask(ctx context.Context, task *BalancerTask) error
	DropBalancerTask(ctx context.Context) error

	// Coordinator interaction
	UpdateCoordinator(ctx context.Context, address string) error
	GetCoordinator(ctx context.Context) (string, error)
	ListRouters(ctx context.Context) ([]*Router, error)

	// Sequences for reference relation
	CreateSequence(ctx context.Context, seqName string, initialValue int64) ([]QdbStatement, error)
	CheckSequence(ctx context.Context, seqName string) (bool, error)
	ListSequences(ctx context.Context) ([]string, error)
	AlterSequenceAttach(ctx context.Context, seqName string, relationFQN *rfqn.RelationFQN, colName string) ([]QdbStatement, error)
	GetRelationSequence(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]string, error)
	NextRange(ctx context.Context, seqName string, rangeSize uint64) (*SequenceIdRange, error)
	CurrVal(ctx context.Context, seqName string) (int64, error)
	DropSequence(ctx context.Context, seqName string, force bool) error
	GetSequenceRelations(ctx context.Context, seqName string) ([]*rfqn.RelationFQN, error)
	AlterSequenceDetachRelation(ctx context.Context, rel *rfqn.RelationFQN) ([]QdbStatement, error)
}

type TwoPhaseTxState string

/* XXX: note that this is data-plane two phase transaction state,
* not control-plane transfer task state */
const (
	TwoPhaseInitState  TwoPhaseTxState = "TxInitState"
	TwoPhaseP1         TwoPhaseTxState = "PrepareDone"
	TwoPhaseP2         TwoPhaseTxState = "Done"
	TwoPhaseP2Rejected TwoPhaseTxState = "DoneRejected"
)

type TwoPhaseTxMetaKeeper interface {
	SetTxMetaStorage(context.Context, []string) error
	GetTxMetaStorage(context.Context) ([]string, error)
}

// Distributed (2pc) commit state keeper.
// Could be ether local storage or ETCD
type DCStateKeeper interface {
	RecordTwoPhaseMembers(ctx context.Context, gid string, shards []string) error
	ChangeTxStatus(ctx context.Context, gid string, state TwoPhaseTxState, curExpectedState TwoPhaseTxState) error

	ListTXNames(ctx context.Context) ([]string, error)
	// Deprecated: Use TXInfos
	GetTXs(ctx context.Context) (map[string]*TwoPCInfo, error)

	TXInfo(ctx context.Context, gid string) (TwoPCInfo, error)
	TXInfos(ctx context.Context) ([]TwoPCInfo, error)

	AcquireTxOwnership(ctx context.Context, gid string, create bool, lock bool) (bool, error)
	ReleaseTxOwnership(ctx context.Context, gid string) error

	TXStatus(ctx context.Context, gid string) (TwoPhaseTxState, error)
	TXCohortShards(ctx context.Context, gid string) ([]string, error)

	RemoveTXData(ctx context.Context, gid string) (bool, error)
	ClearTxStatuses(ctx context.Context, crazyDrop bool, gids []string) ([]string, error)
}

type XDCStateKeeper interface {
	TopologyKeeper
	DCStateKeeper
	TwoPhaseTxMetaKeeper
}

// XQDB means extended QDB
// The coordinator should use an etcd-based implementation to keep the distributed state in sync.
type XQDB interface {
	// routing schema
	QDB
	// router topology
	TopologyKeeper
	// data move state
	ShardingSchemaKeeper
	TransferXactKeeper
	TXManager
	TaskStateKeeper
	TwoPhaseTxMetaKeeper

	TryCoordinatorLock(ctx context.Context, addr string) error

	Snapshot() XQDB
}

type StateKeeperQDB interface {
	XQDB
	DCStateKeeper
}

func NewXQDB(qdbType string) (XQDB, error) {
	switch qdbType {
	case "etcd":
		return NewEtcdQDB(config.CoordinatorConfig().QdbAddrs, config.CoordinatorConfig().EtcdMaxSendBytes)
	case "mem":
		return GetMemQDB()
	case "mem_pg":
		return GetMemPgQDB()
	default:
		return nil, fmt.Errorf("qdb implementation %s is invalid", qdbType)
	}
}

func NewDataPlaneTwoPhaseStateKeeper(qdbType string) (XDCStateKeeper, error) {
	switch qdbType {
	/* ETCD to be supported */
	case "mem":
		return GetMemQDB()
	case "mem_pg":
		return GetMemPgQDB()
	default:
		return nil, fmt.Errorf("qdb implementation %s is invalid", qdbType)
	}
}

type TxStatus string

const (
	Planned     = TxStatus("planned")
	Locked      = TxStatus("locked")
	AwaitedPIDs = TxStatus("awaited_pids")
	DataCopied  = TxStatus("data_copied")
)

// DataTransferTransaction contains information about data transfer
// from one shard to another
type DataTransferTransaction struct {
	ToShardId   string   `json:"to_shard"`
	FromShardId string   `json:"from_shard"`
	Status      TxStatus `json:"status"`
}
