package spqrparser

import (
	"time"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/router/rfqn"
)

type GroupByClause any

type GroupByClauseEmpty struct {
	GroupByClause
}

type GroupBy struct {
	GroupByClause
	Col []*lyx.ColumnRef
}

type Show struct {
	Kind    int
	Cmd     string
	Columns []string
	Where   lyx.Node
	Order   lyx.Node
	GroupBy GroupByClause
}

type Help struct {
	CommandName string
}

func (*Help) iStatement() {}

type Set struct {
	Element Statement
}

type Create struct {
	Element Statement
}

func (*Create) iStatement() {}

type Drop struct {
	Element       DropSelector
	CascadeDelete bool
	IfExists      bool
}

func (*Drop) iStatement() {}

type DropSelector interface {
	SetID(string)
}

type CreateStmt interface {
	iCreate()
}

type Rename struct {
	Element RenameStmt
	NewID   string
}

func (*Rename) iStatement() {}

type RenameStmt interface {
	iRename()
}

type TraceStmt struct {
	Client uint
	All    bool
}

func (*TraceStmt) iStatement() {}

type StopTraceStmt struct {
}

func (*StopTraceStmt) iStatement() {}

type DropStmt interface {
	iDrop()
}

type CallStmt interface {
	iCall()
}

type Call struct {
	FuncName string
	Args     []string
}

func (*Call) iStatement() {}
func (*Call) iCall()      {}

type DistributionDefinition struct {
	ID                   string
	ColTypes             []string
	Replicated           bool
	AutoIncrementEntries []AutoIncrementEntry
	DefaultShard         string
	IfNotExists          bool
}

type ReferenceRelationDefinition struct {
	TableName            *rfqn.RelationFQN
	AutoIncrementEntries []*AutoIncrementEntry
	ShardIDs             []string
	IfNotExists          bool
}

type UniqueIndexDefinition struct {
	ID        string
	TableName *rfqn.RelationFQN
	Columns   []TypedColRef
}

type AutoIncrementEntry struct {
	Column string
	Start  uint64
}

type KeyRangeBound struct {
	Pivots [][]byte
}

type KeyRangeDefinition struct {
	LowerBound   *KeyRangeBound
	ShardID      string
	KeyRangeID   string
	Distribution *DistributionSelector
	IfNotExists  bool
}

type KeyRangesForDistributionDefinition struct {
	Distribution *DistributionSelector
	Shards       []string
	DataKeyRange *CustomDistributionRange
}

type CustomDistributionRange struct {
	LowerBound *KeyRangeBound
	UpperBound *KeyRangeBound
}

type ShardDefinition struct {
	Id      string
	Options []GenericOption

	Force  bool
	DryRun bool
}

type GenericOption struct {
	Action OptionAction
	Name   string
	Arg    string
}

type OptionAction int

const (
	OptionActionUnspecified = iota
	OptionActionSet
	OptionActionAdd
	OptionActionDrop
)

type AlterShard struct {
	Shard   *ShardSelector
	Element Statement
}

type AlterShardOptions struct {
	Options []GenericOption
}

func (*AlterShardOptions) iStatement() {}

func (*KeyRangeDefinition) iCreate()                 {}
func (*KeyRangesForDistributionDefinition) iCreate() {}
func (*ShardDefinition) iCreate()                    {}
func (*DistributionDefinition) iCreate()             {}
func (*ReferenceRelationDefinition) iCreate()        {}
func (*UniqueIndexDefinition) iCreate()              {}

type SplitKeyRange struct {
	Border         *KeyRangeBound
	KeyRangeFromID string
	KeyRangeID     string
}

type UniteKeyRange struct {
	KeyRangeIDL string
	KeyRangeIDR string
}

type MoveKeyRange struct {
	DestShardID string
	KeyRangeID  string
	MetaOnly    bool
}

type RedistributeKeyRange struct {
	DestShardID string
	KeyRangeID  string
	BatchSize   int
	Id          string
	Check       bool
	Apply       bool
	NoWait      bool
}

type RebalanceDistribution struct {
	Distribution *DistributionSelector
	Shards       []string
	DataKeyRange *CustomDistributionRange
	BatchSize    int
	DryRun       bool
}

type StopRebalance struct{}

type KeyRangeSelector struct {
	KeyRangeID string
}

func (s *KeyRangeSelector) SetID(id string) {
	s.KeyRangeID = id
}

type DistributionSelector struct {
	ID string
}

func (s *DistributionSelector) SetID(id string) {
	s.ID = id
}

type ReferenceRelationSelector struct {
	ID string
}

func (s *ReferenceRelationSelector) SetID(id string) {
	s.ID = id
}

type UniqueIndexSelector struct {
	ID string
}

func (s *UniqueIndexSelector) SetID(id string) {
	s.ID = id
}

type ShardSelector struct {
	ID string
}

func (s *ShardSelector) SetID(id string) {
	s.ID = id
}

type TaskGroupSelector struct {
	ID string
}

func (s *TaskGroupSelector) SetID(id string) {
	s.ID = id
}

type MoveTaskSelector struct {
	ID string
}

func (s *MoveTaskSelector) SetID(id string) {
	s.ID = id
}

type RedistributeTaskSelector struct {
	ID string
}

func (s *RedistributeTaskSelector) SetID(id string) {
	s.ID = id
}

func (*KeyRangeSelector) iDrop()          {}
func (*DistributionSelector) iDrop()      {}
func (*ReferenceRelationSelector) iDrop() {}
func (*UniqueIndexSelector) iDrop()       {}
func (*ShardSelector) iDrop()             {}
func (*TaskGroupSelector) iDrop()         {}
func (*MoveTaskSelector) iDrop()          {}
func (*RedistributeTaskSelector) iDrop()  {}

func (*KeyRangeSelector) iRename() {}

type Lock struct {
	KeyRangeID string
}

type Unlock struct {
	KeyRangeID string
}

type Listen struct {
	addr string
}
type Shutdown struct{}

type Kill struct {
	Cmd      string
	Target   uint
	TargetID string
}

type System struct {
	Reload      bool
	Restart     bool
	RotateLog   bool
	Rebootstrap bool
	SetGUC      string
	SetValue    string
}

type AlterSystemMigration struct {
	Name  string
	Value string
	Reset bool
}

func (*AlterSystemMigration) iStatement() {}

type Privilege string

type GrantStmt struct {
	IsGrant bool

	Privileges []Privilege
	Objtype    string
	Objects    []*rfqn.RelationFQN

	Grantees []string
}

func (GrantStmt) iStatement() {}

type PrivTarget struct {
	Objtype string
	Objs    []*rfqn.RelationFQN
}

type InvalidateCacheTarget string

const (
	StaleClientsInvalidateTarget       = InvalidateCacheTarget("STALE CLIENTS")
	BackendConnectionsInvalidateTarget = InvalidateCacheTarget("BACKENDS")
	SchemaCacheInvalidateTarget        = InvalidateCacheTarget("SCHEMA CACHE")
)

type Invalidate struct {
	Target   InvalidateCacheTarget
	Hostname string
}

type SyncReferenceTables struct {
	ShardID          string
	RelationSelector string
}

type AlterReferenceTableStorage struct {
	RelationSelector *rfqn.RelationFQN
	Shards           []string
}

// coordinator

type RegisterRouter struct {
	Addr string
	ID   string
}

type UnregisterRouter struct {
	ID string
}

type Alter struct {
	Element Statement
}

type DistributionAlterStatement interface {
	iAlterDistribution()
}

type AlterDistribution struct {
	Distribution *DistributionSelector
	Element      Statement
}

func (*AlterDistribution) iStatement()         {}
func (*AlterDistribution) iAlterDistribution() {}

type TypedColRef struct {
	Column string
	Type   string
}

type DistributionKeyEntry struct {
	Column       string
	HashFunction string
	Expr         []TypedColRef
}

type DistributedRelation struct {
	Relation             *rfqn.RelationFQN
	DistributionKey      []DistributionKeyEntry
	ReplicatedRelation   bool
	AutoIncrementEntries []*AutoIncrementEntry
	IfNotExists          bool
}

type AttachRelation struct {
	Relations []*DistributedRelation
}

func (*AttachRelation) iStatement()         {}
func (*AttachRelation) iAlterDistribution() {}

type AlterRelation struct {
	Relation *DistributedRelation
}

func (*AlterRelation) iStatement()         {}
func (*AlterRelation) iAlterDistribution() {}

type AlterRelationV2 struct {
	RelationName *rfqn.RelationFQN
	Element      RelationAlterStmt
}

func (*AlterRelationV2) iStatement()         {}
func (*AlterRelationV2) iAlterDistribution() {}

type RelationAlterStmt interface {
	iAlterRelation()
	iStatement()
}

type AlterRelationSchema struct {
	SchemaName string
}

func (*AlterRelationSchema) iStatement()     {}
func (*AlterRelationSchema) iAlterRelation() {}

type AlterRelationDistributionKey struct {
	DistributionKey []DistributionKeyEntry
}

func (*AlterRelationDistributionKey) iStatement()     {}
func (*AlterRelationDistributionKey) iAlterRelation() {}

type RenameDistributionColumn struct {
	OldName string
	NewName string
}

func (*RenameDistributionColumn) iStatement()     {}
func (*RenameDistributionColumn) iAlterRelation() {}

type DetachRelation struct {
	RelationName *rfqn.RelationFQN
	IfExists     bool
}

func (*DetachRelation) iStatement()         {}
func (*DetachRelation) iAlterDistribution() {}

type AlterDefaultShard struct {
	Shard string
}

func (*AlterDefaultShard) iStatement()         {}
func (*AlterDefaultShard) iAlterDistribution() {}

type DropDefaultShard struct {
}

func (*DropDefaultShard) iStatement()         {}
func (*DropDefaultShard) iAlterDistribution() {}

type SequenceSelector struct {
	Name string
}

func (*SequenceSelector) iDrop() {}
func (s *SequenceSelector) SetID(id string) {
	s.Name = id
}

type RetryMoveTaskGroup struct {
	ID     string
	NoWait bool
}

func (*RetryMoveTaskGroup) iStatement() {}

type StopMoveTaskGroup struct {
	ID        string
	Immediate bool
}

func (*StopMoveTaskGroup) iStatement() {}

type ICPointAction struct {
	Act     string
	Timeout time.Duration /* for act = 'sleep' */
}

type InstanceControlPoint struct {
	Name   string
	Enable bool
	A      *ICPointAction
}

func (*InstanceControlPoint) iStatement() {}

type Begin struct{}
type Commit struct{}
type Rollback struct{}

//revive:disable:var-naming
const (
	SHOW_KIND_UNSPEC = 0
	SHOW_KIND_LOCAL  = 1
	SHOW_KIND_GLOBAL = 2
)

//revive:enable:var-naming

// The following constants represent SHOW statements.
const (
	DatabasesStr           = "databases"
	DistributionsStr       = "distributions"
	CoordinatorAddrStr     = "coordinator_address"
	RoutersStr             = "routers"
	ShardsStr              = "shards"
	HostsStr               = "hosts"
	HostsExtendedStr       = "hosts_extended"
	ShardingRules          = "sharding_rules"
	KeyRangesStr           = "key_ranges"
	KeyRangesExtendedStr   = "key_ranges_extended"
	ClientsStr             = "clients"
	PoolsStr               = "pools"
	InstanceStr            = "instance"
	BackendConnectionsStr  = "backend_connections"
	StatusStr              = "status"
	VersionStr             = "version"
	RelationsStr           = "relations"
	TaskGroupStr           = "task_group"
	TaskGroupsStr          = "task_groups"
	PreparedStatementsStr  = "prepared_statements"
	ReferenceRelationsStr  = "reference_relations"
	UnsupportedStr         = "unsupported"
	QuantilesStr           = "time_quantiles"
	SequencesStr           = "sequences"
	SequenceStatsStr       = "sequence_stats"
	IsReadOnlyStr          = "is_read_only"
	TransactionReadOnlyStr = "transaction_read_only"
	MoveStatsStr           = "move_stats"
	TsaCacheStr            = "tsa_cache"
	Users                  = "users"
	MoveTaskStr            = "move_task"
	MoveTasksStr           = "move_tasks"
	UniqueIndexesStr       = "unique_indexes"
	TaskGroupExtendedStr   = "task_group_ext"
	TaskGroupsExtendedStr  = "task_groups_ext"
	RedistributeTasksStr   = "redistribute_tasks"
	ErrorStr               = "errors"
	StartupFinishedStr     = "startup_finished"
	TwoPhaseTXStr          = "two_phase_tx"
	TwoPhaseTXExtStr       = "two_phase_tx_ext"
	TwoPhaseTXStorageStr   = "dcs_storage"
	FileSettingsStr        = "file_settings"
	MigrationsStr          = "migrations"
	TaskGroupWorkersStr    = "task_group_workers"
	ShardsExtendedStr      = "shards_extended"
	MeanKRLockTimeStr      = "mean_key_range_lock_time"
)

// not SHOW target
const (
	ClientStr  = "client"
	BackendStr = "backend"
	TaskStr    = "task"
)

const DefaultKeyRangeSuffix = "DEFAULT"

const (
	ColumnTypeVarchar           = "varchar"
	ColumnTypeVarcharHashed     = "varchar hashed"
	ColumnTypeVarcharDeprecated = "_varchar"
	ColumnTypeInteger           = "integer"
	ColumnTypeUinteger          = "uinteger"
	ColumnTypeUUID              = "uuid"
	ColumnTypeUUIDHashed        = "uuid hashed"
)

// Statement represents a statement.
type Statement interface {
	iStatement()
}

func (*Alter) iStatement()                              {}
func (*Show) iStatement()                               {}
func (*Set) iStatement()                                {}
func (*KeyRangeSelector) iStatement()                   {}
func (*DistributionSelector) iStatement()               {}
func (*ReferenceRelationSelector) iStatement()          {}
func (*UniqueIndexSelector) iStatement()                {}
func (*ShardSelector) iStatement()                      {}
func (*TaskGroupSelector) iStatement()                  {}
func (*MoveTaskSelector) iStatement()                   {}
func (*RedistributeTaskSelector) iStatement()           {}
func (*SequenceSelector) iStatement()                   {}
func (*Lock) iStatement()                               {}
func (*Unlock) iStatement()                             {}
func (*Shutdown) iStatement()                           {}
func (*Listen) iStatement()                             {}
func (*MoveKeyRange) iStatement()                       {}
func (*RedistributeKeyRange) iStatement()               {}
func (*RebalanceDistribution) iStatement()              {}
func (*StopRebalance) iStatement()                      {}
func (*SplitKeyRange) iStatement()                      {}
func (*UniteKeyRange) iStatement()                      {}
func (*DistributionDefinition) iStatement()             {}
func (*ReferenceRelationDefinition) iStatement()        {}
func (*UniqueIndexDefinition) iStatement()              {}
func (*KeyRangeDefinition) iStatement()                 {}
func (*KeyRangesForDistributionDefinition) iStatement() {}
func (*ShardDefinition) iStatement()                    {}
func (*AlterShard) iStatement()                         {}
func (*Kill) iStatement()                               {}
func (*System) iStatement()                             {}
func (*Invalidate) iStatement()                         {}
func (*SyncReferenceTables) iStatement()                {}
func (*AlterReferenceTableStorage) iStatement()         {}
func (*Begin) iStatement()                              {}
func (*Commit) iStatement()                             {}
func (*Rollback) iStatement()                           {}

func (*RegisterRouter) iStatement()   {}
func (*UnregisterRouter) iStatement() {}
