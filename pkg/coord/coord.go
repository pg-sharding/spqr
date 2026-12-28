package coord

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/datatransfers"
	"github.com/pg-sharding/spqr/pkg/icp"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/rrelation"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/tasks"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	mtran "github.com/pg-sharding/spqr/pkg/models/transaction"
	proto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/transferworker"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/cache"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/sethvargo/go-retry"
)

type Coordinator struct {
	qdb         qdb.XQDB
	dcs         qdb.DCStateKeeper
	maxTxnBatch uint16
}

var _ meta.EntityMgr = &Coordinator{}

func NewCoordinator(q qdb.XQDB, d qdb.DCStateKeeper, maxTxnBatch uint16) Coordinator {
	return Coordinator{
		qdb:         q,
		dcs:         d,
		maxTxnBatch: maxTxnBatch,
	}
}

func (lc *Coordinator) Snapshot() meta.EntityMgr {
	qdbSnap := lc.qdb.Snapshot()

	coord := NewCoordinator(qdbSnap, lc.dcs, lc.maxTxnBatch)
	return &coord
}

func (lc *Coordinator) XRecords() []*mtran.XRecord {
	return nil
}

func (lc *Coordinator) StartupFinished() bool {
	return true
}

func (lc *Coordinator) TaskWorkersID() []string {
	return nil
}

func (lc *Coordinator) TaskState(string) (*transferworker.TaskGroupWorkerState, error) {
	return &transferworker.TaskGroupWorkerState{
		Cancel: func() {},
	}, nil
}

// AlterReferenceRelationStorage alters shards, on which reference relation is contained.
func (lc *Coordinator) AlterReferenceRelationStorage(ctx context.Context, relationFQN *rfqn.RelationFQN, shs []string) error {
	return lc.qdb.AlterReferenceRelationStorage(ctx, relationFQN, shs)
}

// AlterReferenceRelationStorageAdvanced implements meta.EntityMgr.
func (lc *Coordinator) AlterReferenceRelationStorageAdvanced(_ context.Context, _ *rfqn.RelationFQN, _ []string) error {
	return ErrNotCoordinator
}

// SyncReferenceRelations implements meta.EntityMgr.
func (lc *Coordinator) SyncReferenceRelations(ctx context.Context, relationFQNs []*rfqn.RelationFQN, destShard string) error {
	for _, qualName := range relationFQNs {
		rel, err := lc.GetReferenceRelation(ctx, qualName)
		if err != nil {
			return err
		}

		if len(rel.ShardIDs) == 0 {
			// XXX: should we error-our here?
			return fmt.Errorf("failed to sync reference relation with no storage shards: %v", qualName)
		}
		fromShard := rel.ShardIDs[0]

		// XXX: should we ignore the command/error here?
		destShards := rel.ShardIDs
		if !slices.Contains(rel.ShardIDs, destShard) {
			destShards = append(rel.ShardIDs, destShard)
		}

		if err = datatransfers.SyncReferenceRelationCheck(ctx, fromShard, destShard, rel, lc); err != nil {
			return err
		}

		if err = datatransfers.SyncReferenceRelation(ctx, fromShard, destShard, rel, lc.qdb); err != nil {
			return err
		}

		if err := lc.qdb.AlterReferenceRelationStorage(ctx, qualName, destShards); err != nil {
			return err
		}
	}

	return nil
}

// AddDataShard implements meta.EntityMgr.
func (lc *Coordinator) AddDataShard(ctx context.Context, shard *topology.DataShard, force bool, dryRun bool) error {
	for _, opt := range shard.Options() {
		if opt.Name == "host" {
			if _, err := topology.ParseSingleHostSpec(opt.Arg); err != nil {
				return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid host format: expected 'host:port[:availability_zone]', actually '%s'", opt.Arg)
			}
		}
	}

	if !force {
		if err := lc.checkShardMigration(ctx, shard); err != nil {
			return err
		}
	}

	if dryRun {
		return nil
	}

	return lc.qdb.AddShard(ctx, topology.DataShardToDB(shard))
}

func (lc *Coordinator) AlterShardOptions(ctx context.Context, shardID string, changes []topology.GenericOption) error {
	shard, err := lc.GetShard(ctx, shardID)
	if err != nil {
		return err
	}

	hi := shard.Infos()
	updatedOpts := make([]topology.GenericOption, len(hi.Options))
	copy(updatedOpts, hi.Options)

	compareOpts := func(o1 topology.GenericOption, o2 topology.GenericOption) (bool, error) {
		if o1.Name != o2.Name {
			return false, nil
		}

		if o1.Name != "host" {

			return o1.Arg == o2.Arg, nil

		} else {
			/* XXX: thats very bad to re-parse something twice, but
			* refactoring of this piece is not worth it right now. */
			parsed1, err := topology.ParseSingleHostSpec(o1.Arg)
			if err != nil {
				return false, err
			}

			parsed2, err := topology.ParseSingleHostSpec(o2.Arg)
			if err != nil {
				return false, err
			}

			return parsed1.Address == parsed2.Address, nil
		}
	}

	for _, change := range changes {

		optionNameCount := 0
		optionValueCount := 0
		for _, o := range updatedOpts {
			if o.Name == change.Name {
				optionNameCount++
				if ok, err := compareOpts(o, change); err != nil {
					return err
				} else if ok {
					optionValueCount++
				}
			}
		}

		switch change.Action {
		case topology.GenericOptionActionUnspecified:
			fallthrough
		case topology.GenericOptionActionAdd:
			if optionValueCount > 0 {
				return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" with value \"%s\" provided more than once", change.Name, change.Arg))
			}
			updatedOpts = append(updatedOpts, topology.GenericOption{Name: change.Name, Arg: change.Arg})
		case topology.GenericOptionActionSet:
			if optionNameCount == 0 {
				return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" not found", change.Name))
			}

			if change.Name != "host" {
				if optionNameCount > 1 {
					return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" has multiple values provided", change.Name))
				}
				ind := slices.IndexFunc(updatedOpts, func(o topology.GenericOption) bool { return o.Name == change.Name })
				updatedOpts[ind].Arg = change.Arg
			} else {
				// change topology
				// parse host spec. Should be single host.
				h, err := topology.ParseSingleHostSpec(change.Arg)
				if err != nil {
					return err
				}

				found := false
				for _, oldH := range hi.Hosts {
					if oldH.Address == h.Address {
						found = true
						break
					}
				}

				if !found {
					return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed host specification").Detail(fmt.Sprintf("host %s not found", h.Address))
				}

				for i := range updatedOpts {
					if updatedOpts[i].Name == "host" {
						if ok, err := compareOpts(updatedOpts[i], change); err != nil {
							return err
						} else if ok {
							updatedOpts[i].Arg = change.Arg
						}
					}
				}
			}

		case topology.GenericOptionActionDrop:
			// Drop all
			if change.Arg == "" {
				if optionNameCount == 0 {
					return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" not found", change.Name))
				}

				for i, updatedOpt := range slices.Backward(updatedOpts) {
					if change.Name == updatedOpt.Name {
						updatedOpts = slices.Delete(updatedOpts, i, i+1)
					}
				}
			} else { // Drop option with specific value
				if optionValueCount == 0 {
					return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" with value \"%s\" not found", change.Name, change.Arg))
				}

				ind := slices.IndexFunc(updatedOpts, func(o topology.GenericOption) bool {
					ok, err := compareOpts(o, change)
					if err != nil {
						/* XXX: Should not happen */
						return false
					}
					return ok
				})
				if ind == -1 {
					return spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR, "malformed options array").Hint(fmt.Sprintf("option \"%s\" with value \"%s\" not found", change.Name, change.Arg))
				}
				updatedOpts = slices.Delete(updatedOpts, ind, ind+1)
			}
		}
	}

	shard.SetOptions(updatedOpts)

	return lc.qdb.AlterShard(ctx, topology.DataShardToDB(shard))
}

func (lc *Coordinator) SetShardOptions(ctx context.Context, shardID string, options []topology.GenericOption) error {
	dbshard := topology.DataShardToDB(topology.NewDataShard(shardID, config.DataShard, options))
	return lc.qdb.AlterShard(ctx, dbshard)
}

// AddWorldShard implements meta.EntityMgr.
func (lc *Coordinator) AddWorldShard(_ context.Context, _ *topology.DataShard) error {
	panic("unimplemented")
}

// AlterDistributedRelation implements meta.EntityMgr.
func (lc *Coordinator) AlterDistributedRelation(ctx context.Context, id string, rel *distributions.DistributedRelation) error {
	if !rel.ReplicatedRelation && len(rel.ColumnSequenceMapping) > 0 {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "sequences are supported for replicated relations only")
	}
	qdbRel := distributions.DistributedRelationToDB(rel)
	stmts, err := lc.qdb.AlterDistributedRelation(ctx, id, qdbRel)
	if err != nil {
		return err
	}

	qualifiedName := rel.QualifiedName()
	for colName, seqName := range rel.ColumnSequenceMapping {
		attachSeqStmts, err := lc.qdb.AlterSequenceAttach(ctx, seqName, &qualifiedName, colName)
		if err != nil {
			return err
		}
		stmts = append(stmts, attachSeqStmts...)
	}

	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

// AlterDistributedRelationDistributionKey implements meta.EntityMgr.
func (lc *Coordinator) AlterDistributedRelationDistributionKey(ctx context.Context, id string, relation *rfqn.RelationFQN, distributionKey []distributions.DistributionKeyEntry) error {
	if id == distributions.REPLICATED {
		return fmt.Errorf("setting distribution key is forbidden for reference relations")
	}
	ds, err := lc.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	if len(ds.ColTypes) != len(distributionKey) {
		return fmt.Errorf("cannot alter relation \"%s\" distribution key: numbers of columns mismatch", relation.String())
	}
	return lc.qdb.AlterDistributedRelationDistributionKey(ctx, id, relation, distributions.DistributionKeyToDB(distributionKey))
}

// AlterDistributedRelationSchema implements meta.EntityMgr.
func (lc *Coordinator) AlterDistributedRelationSchema(ctx context.Context, id string, relation *rfqn.RelationFQN, schemaName string) error {
	if id == distributions.REPLICATED {
		return lc.qdb.AlterReplicatedRelationSchema(ctx, distributions.REPLICATED, relation, schemaName)
	}
	return lc.qdb.AlterDistributedRelationSchema(ctx, id, relation, schemaName)
}

// BatchMoveKeyRange implements meta.EntityMgr.
func (lc *Coordinator) BatchMoveKeyRange(_ context.Context, _ *kr.BatchMoveKeyRange, _ *tasks.MoveTaskGroupIssuer, _ icp.ICPContextHolder) error {
	panic("unimplemented")
}

// Cache implements meta.EntityMgr.
func (lc *Coordinator) Cache() *cache.SchemaCache {
	panic("unimplemented")
}

// CreateReferenceRelation implements meta.EntityMgr.
func (lc *Coordinator) CreateReferenceRelation(ctx context.Context, r *rrelation.ReferenceRelation, entry []*rrelation.AutoIncrementEntry) error {
	selectedDistribId := distributions.REPLICATED

	statements := make([]qdb.QdbStatement, 0)
	if _, err := lc.GetDistribution(ctx, selectedDistribId); err != nil {
		err := lc.CreateDistribution(ctx, &distributions.Distribution{Id: selectedDistribId})
		if err != nil {
			spqrlog.Zero.Debug().Err(err).Msg("failed to setup REPLICATED distribution (prepare phase)")
			return err
		}
	}

	ret := map[string]string{}
	for _, entry := range entry {
		/* Ahh... fix this*/
		ret[entry.Column] = distributions.SequenceName(r.RelationName.RelationName, entry.Column)
	}

	r.ColumnSequenceMapping = ret

	// Claim the relation first: its sequences must not be created or attached for a relation that already exists.
	createRefRelStmts, err := lc.qdb.CreateReferenceRelation(ctx, rrelation.RefRelationToDB(r))
	if err != nil {
		return err
	}
	statements = append(statements, createRefRelStmts...)

	for _, entry := range entry {
		seqName := ret[entry.Column]
		createSeqStmts, err := lc.qdb.CreateSequence(ctx, seqName, int64(entry.Start))
		if err != nil {
			return err
		}
		statements = append(statements, createSeqStmts...)
		seqAttachStmts, err := lc.qdb.AlterSequenceAttach(ctx, seqName, r.RelationName, entry.Column)
		if err != nil {
			return err
		}
		statements = append(statements, seqAttachStmts...)
	}

	if err := lc.qdb.ExecNoTransaction(ctx, statements); err != nil {
		return err
	}

	return lc.AlterDistributionAttach(ctx, selectedDistribId, []*distributions.DistributedRelation{
		{
			Relation:              r.QualifiedName(),
			ReplicatedRelation:    true,
			ColumnSequenceMapping: ret,
		},
	})
}

// CurrVal implements meta.EntityMgr.
func (lc *Coordinator) CurrVal(ctx context.Context, seqName string) (int64, error) {
	return lc.qdb.CurrVal(ctx, seqName)
}

// DropDistribution implements meta.EntityMgr.
func (lc *Coordinator) DropDistribution(ctx context.Context, id string) error {
	stmts := make([]qdb.QdbStatement, 0)
	if id == distributions.REPLICATED {
		ds, err := lc.qdb.GetDistribution(ctx, id)
		if err != nil {
			return err
		}
		for _, r := range ds.Relations {
			dropRefRelStmts, err := lc.qdb.DropReferenceRelation(ctx, r.QualifiedName())
			if err != nil {
				return err
			}
			stmts = append(stmts, dropRefRelStmts...)
		}
	}
	dropDistStmts, err := lc.qdb.DropDistribution(ctx, id)
	if err != nil {
		return err
	}
	stmts = append(stmts, dropDistStmts...)
	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

// DropKeyRange implements meta.EntityMgr.
func (lc *Coordinator) DropKeyRange(ctx context.Context, id string) ([]qdb.QdbStatement, error) {
	return lc.qdb.DropKeyRange(ctx, id)
}

// DropKeyRangeAll implements meta.EntityMgr.
func (lc *Coordinator) DropKeyRangeAll(ctx context.Context) error {
	krs, err := lc.qdb.ListAllKeyRanges(ctx)
	if err != nil {
		return err
	}
	if err := lc.qdb.DropKeyRangeAll(ctx); err != nil {
		return err
	}

	krIDs := make([]string, len(krs))
	for _, kr := range krs {
		krIDs = append(krIDs, kr.KeyRangeID)
	}

	return UpdateKeyRangeMeta(ctx, []*proto.MetaTransactionGossipCommand{
		{
			DropKeyRange: &proto.DropKeyRangeGossip{
				Id: krIDs,
			},
		},
	})
}

// DropReferenceRelation implements meta.EntityMgr.
func (lc *Coordinator) DropReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) error {
	stmts, err := lc.qdb.DropReferenceRelation(ctx, relationFQN)
	if err != nil {
		return err
	}
	detachStmts, err := lc.qdb.AlterDistributionDetach(ctx, distributions.REPLICATED, relationFQN)
	if err != nil {
		return err
	}
	stmts = append(stmts, detachStmts...)
	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

// DropSequence implements meta.EntityMgr.
func (lc *Coordinator) DropSequence(ctx context.Context, name string, force bool) error {
	return lc.qdb.DropSequence(ctx, name, force)
}

// DropShard implements meta.EntityMgr.
func (lc *Coordinator) DropShard(ctx context.Context, shardId string) error {
	return lc.qdb.DropShard(ctx, shardId)
}

// GetBalancerTask implements meta.EntityMgr.
func (lc *Coordinator) GetBalancerTask(ctx context.Context) (*tasks.BalancerTask, error) {
	taskDb, err := lc.qdb.GetBalancerTask(ctx)
	if err != nil {
		return nil, err
	}
	return tasks.BalancerTaskFromDb(taskDb), nil
}

// GetCoordinator implements meta.EntityMgr.
func (lc *Coordinator) GetCoordinator(ctx context.Context) (string, error) {
	return lc.qdb.GetCoordinator(ctx)
}

// GetShard implements meta.EntityMgr.
func (lc *Coordinator) GetShard(ctx context.Context, shardID string) (*topology.DataShard, error) {
	sh, err := lc.qdb.GetShard(ctx, shardID)
	if err != nil {
		return nil, err
	}
	return topology.DataShardFromDB(sh), nil
}

// ListAllKeyRanges implements meta.EntityMgr.
func (lc *Coordinator) ListAllKeyRanges(ctx context.Context) ([]*kr.KeyRange, error) {
	keyRanges, err := lc.qdb.ListAllKeyRanges(ctx)
	if err != nil {
		return nil, err
	}

	krs := make([]*kr.KeyRange, 0, len(keyRanges))
	dsIdColTypes := make(map[string][]string)
	for _, keyRange := range keyRanges {
		var colTypes []string
		ok := false
		if colTypes, ok = dsIdColTypes[keyRange.DistributionId]; !ok {
			ds, err := lc.qdb.GetDistribution(ctx, keyRange.DistributionId)
			if err != nil {
				return nil, err
			}
			colTypes = ds.ColTypes
			dsIdColTypes[ds.ID] = ds.ColTypes
		}
		kRange, err := kr.KeyRangeFromDB(keyRange, colTypes)
		if err != nil {
			return nil, err
		}
		krs = append(krs, kRange)
	}

	return krs, nil
}

func (lc *Coordinator) ListKeyRangeLocks(ctx context.Context) ([]string, error) {
	return lc.qdb.ListLockedKeyRanges(ctx)
}

// ListReferenceRelations implements meta.EntityMgr.
func (lc *Coordinator) ListReferenceRelations(ctx context.Context) ([]*rrelation.ReferenceRelation, error) {
	var ret []*rrelation.ReferenceRelation
	rrs, err := lc.qdb.ListReferenceRelations(ctx)
	if err != nil {
		return nil, err
	}

	for _, r := range rrs {
		ret = append(ret, rrelation.RefRelationFromDB(r))
	}

	return ret, nil
}

// ListRouters implements meta.EntityMgr.
func (lc *Coordinator) ListRouters(ctx context.Context) ([]*topology.Router, error) {
	resp, err := lc.qdb.ListRouters(ctx)
	if err != nil {
		return nil, err
	}
	var retRouters []*topology.Router

	for _, v := range resp {
		retRouters = append(retRouters, &topology.Router{
			ID:      v.ID,
			Address: v.Address,
			State:   v.State,
		})
	}

	return retRouters, nil
}

// AlterReferenceRelationStorageAdvanced implements meta.EntityMgr.
func (lc *Coordinator) GetRouterMetadataHash(context.Context, *topology.Router) (uint64, error) {
	return 0, ErrNotCoordinator
}

// Move moves a key range identified by req.Krid to a new shard specified by req.ShardId
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - req (*kr.MoveKeyRange): a pointer to a MoveKeyRange object containing the necessary information for the move operation.
//
// Returns:
// - error: an error if the move operation encounters any issues.
func (lc *Coordinator) Move(ctx context.Context, req *kr.MoveKeyRange, _ icp.ICPContextHolder) error {
	if !req.MetaOnly {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "cannot move the data in local coordinator").Hint("use MOVE KEY RANGE ... META ONLY to only update key range metadata")
	}
	var krmv *qdb.KeyRange
	var err error
	if krmv, err = lc.qdb.CheckLockedKeyRange(ctx, req.KeyRangeID); err != nil {
		return err
	}

	ds, err := lc.qdb.GetDistribution(ctx, krmv.DistributionId)
	if err != nil {
		return err
	}

	reqKr, err := kr.KeyRangeFromDB(krmv, ds.ColTypes)
	if err != nil {
		return err
	}
	reqKr.ShardID = req.ShardID

	// TODO: move check to meta layer
	if err := meta.ValidateKeyRangeForModify(ctx, lc, reqKr); err != nil {
		return err
	}
	tranMngr := meta.NewTranEntityManager(lc)
	if err := tranMngr.UpdateKeyRange(ctx, reqKr, ds.ColTypes); err != nil {
		return err
	}
	if err := tranMngr.ExecNoTran(ctx); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "failed to update a new key range: %s", err)
	}
	return nil
}

// NextVal implements meta.EntityMgr.
func (lc *Coordinator) NextRange(ctx context.Context, seqName string, rangeSize uint64) (*qdb.SequenceIdRange, error) {
	return lc.qdb.NextRange(ctx, seqName, rangeSize)
}

// QDB implements meta.EntityMgr.
func (lc *Coordinator) QDB() qdb.QDB {
	return lc.qdb
}

// DCStateKeeper implements meta.EntityMgr.
func (lc *Coordinator) DCStateKeeper() qdb.DCStateKeeper {
	/* this is actually used by router, so we have to provide one */
	return lc.dcs
}

// RedistributeKeyRange implements meta.EntityMgr.
func (lc *Coordinator) RedistributeKeyRange(_ context.Context, _ *kr.RedistributeKeyRange, _ icp.ICPContextHolder) error {
	panic("unimplemented")
}

func (lc *Coordinator) RebalanceDistribution(_ context.Context, _ *kr.RebalanceDistribution) (*kr.RebalanceDistributionReply, error) {
	return nil, spqrerror.New(spqrerror.SPQR_NOT_IMPLEMENTED, "RebalanceDistribution requires a clustered coordinator")
}

// RegisterRouter implements meta.EntityMgr.
func (lc *Coordinator) RegisterRouter(ctx context.Context, r *topology.Router) error {
	return lc.qdb.AddRouter(ctx, qdb.NewRouter(r.Address, r.ID, qdb.OPENED))
}

// DropBalancerTask implements meta.EntityMgr.
func (lc *Coordinator) DropBalancerTask(ctx context.Context) error {
	return lc.qdb.DropBalancerTask(ctx)
}

// RenameKeyRange implements meta.EntityMgr.
func (lc *Coordinator) RenameKeyRange(ctx context.Context, krID string, krIDNew string) error {
	if _, err := lc.GetKeyRange(ctx, krIDNew); err == nil {
		return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, fmt.Sprintf("key range '%s' already exists", krIDNew))
	}
	lockCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	keyRange, err := lc.LockKeyRangeOps(lockCtx, krID)
	if err != nil {
		return err
	}
	defer func() {
		_ = lc.UnlockKeyRangeOps(ctx, krID)
	}()
	if !config.CoordinatorConfig().UseSPQRGuard {
		return lc.qdb.RenameKeyRange(ctx, krID, krIDNew)
	}
	if err := updateKeyRangeMetaOnShard(ctx, keyRange.ShardID, datatransfers.InsertKeyRangeMeta, krIDNew); err != nil {
		return err
	}
	if err := lc.qdb.RenameKeyRange(ctx, krID, krIDNew); err != nil {
		return err
	}
	return updateKeyRangeMetaOnShard(ctx, keyRange.ShardID, datatransfers.DeleteKeyRangeMeta, krID)
}

// RetryMoveTaskGroup implements meta.EntityMgr.
func (lc *Coordinator) RetryMoveTaskGroup(_ context.Context, _ string, _ bool, _ icp.ICPContextHolder) error {
	panic("unimplemented")
}

// StopMoveTaskGroup implements meta.EntityMgr
func (lc *Coordinator) StopMoveTaskGroup(ctx context.Context, id string, immediate bool) error {
	return lc.QDB().AddMoveTaskGroupStopFlag(ctx, id, immediate)
}

// SyncRouterCoordinatorAddress implements meta.EntityMgr.
func (lc *Coordinator) SyncRouterCoordinatorAddress(_ context.Context, _ *topology.Router) error {
	panic("unimplemented")
}

// SyncRouterMetadata implements meta.EntityMgr.
func (lc *Coordinator) SyncRouterMetadata(_ context.Context, _ *topology.Router) error {
	panic("unimplemented")
}

// UnregisterRouter implements meta.EntityMgr.
func (lc *Coordinator) UnregisterRouter(ctx context.Context, rID string) error {
	spqrlog.Zero.Debug().
		Str("router", rID).
		Msg("unregister router")
	if rID == "*" {
		return lc.qdb.DeleteRouterAll(ctx)
	}
	return lc.qdb.DeleteRouter(ctx, rID)
}

// UpdateCoordinator implements meta.EntityMgr.
func (lc *Coordinator) UpdateCoordinator(ctx context.Context, address string) error {
	return lc.qdb.UpdateCoordinator(ctx, address)
}

// WriteBalancerTask implements meta.EntityMgr.
func (lc *Coordinator) WriteBalancerTask(ctx context.Context, task *tasks.BalancerTask) error {
	return lc.qdb.WriteBalancerTask(ctx, tasks.BalancerTaskToDb(task))
}

// GetMoveTaskGroup retrieves the MoveTask group from the local coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
//
// Returns:
// - *tasks.MoveTaskGroup: the retrieved task group, or nil if an error occurred.
// - error: an error if the retrieval process fails.
func (lc *Coordinator) ListMoveTaskGroups(ctx context.Context) (map[string]*tasks.MoveTaskGroup, error) {
	taskGroupsDb, err := lc.qdb.ListTaskGroups(ctx)
	if err != nil {
		return nil, err
	}
	res := map[string]*tasks.MoveTaskGroup{}
	for id, tgDb := range taskGroupsDb {
		task, err := lc.qdb.GetMoveTaskByGroup(ctx, id)
		if err != nil {
			return nil, err
		}
		totalKeys, err := lc.qdb.GetMoveTaskGroupTotalKeys(ctx, id)
		if err != nil {
			return nil, err
		}

		res[id] = tasks.TaskGroupFromDb(id, tgDb, task, totalKeys)
	}
	return res, nil
}

// GetMoveTaskGroup retrieves the MoveTask group from the local coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
//
// Returns:
// - *tasks.MoveTaskGroup: the retrieved task group, or nil if an error occurred.
// - error: an error if the retrieval process fails.
func (lc *Coordinator) GetMoveTaskGroup(ctx context.Context, id string) (*tasks.MoveTaskGroup, error) {
	group, err := lc.qdb.GetMoveTaskGroup(ctx, id)
	if err != nil {
		return nil, err
	}
	task, err := lc.qdb.GetMoveTaskByGroup(ctx, id)
	if err != nil {
		return nil, err
	}
	totalKeys, err := lc.qdb.GetMoveTaskGroupTotalKeys(ctx, id)
	if err != nil {
		return nil, err
	}

	return tasks.TaskGroupFromDb(id, group, task, totalKeys), nil
}

// GetMoveTask retrieves the MoveTask from the coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - id (string): the ID of the task to be retrieved
//
// Returns:
// - *tasks.MoveTask: the retrieved move task, or nil if an error occurred.
// - error: an error if the retrieval process fails.
func (lc *Coordinator) GetMoveTask(ctx context.Context, id string) (*tasks.MoveTask, error) {
	task, err := lc.qdb.GetMoveTask(ctx, id)
	if err != nil {
		return nil, err
	}
	return tasks.TaskFromDb(task), err
}

func (lc *Coordinator) ListMoveTasks(ctx context.Context) (map[string]*tasks.MoveTask, error) {
	tasksDB, err := lc.qdb.ListMoveTasks(ctx)
	if err != nil {
		return nil, err
	}
	res := make(map[string]*tasks.MoveTask)
	for id, taskDB := range tasksDB {
		res[id] = tasks.TaskFromDb(taskDB)
	}
	return res, nil
}

func (lc *Coordinator) DropMoveTask(ctx context.Context, id string, isCascade bool) error {
	task, err := lc.GetMoveTask(ctx, id)
	if err != nil {
		return err
	}
	status, err := lc.GetTaskGroupStatus(ctx, task.TaskGroupID)
	if err != nil {
		return err
	}
	if status != nil && status.State != tasks.TaskGroupError {
		return fmt.Errorf("cannot remove move task: it's forbidden to remove move tasks when its task group is being executed")
	}
	if isCascade {
		krmoves, err := lc.qdb.ListKeyRangeMoves(ctx)
		if err != nil {
			return err
		}
		for _, move := range krmoves {
			if move.KeyRangeID == task.KridTemp {
				if err := lc.qdb.DeleteKeyRangeMove(ctx, move.MoveId, false); err != nil {
					return err
				}
				break
			}
		}
	}
	return lc.qdb.DropMoveTask(ctx, id)
}

// GetDistribution retrieves info about distribution from QDB
// TODO: unit tests
func (lc *Coordinator) GetDistribution(ctx context.Context, id string) (*distributions.Distribution, error) {
	ret, err := lc.qdb.GetDistribution(ctx, id)
	if err != nil {
		return nil, err
	}
	ds := distributions.DistributionFromDB(ret)

	/* TODO: fix that to use ListRelations() */
	for relName := range ds.Relations {
		qualifiedName, err := rfqn.ParseFQN(relName)
		if err != nil {
			return nil, err
		}
		mapping, err := lc.qdb.GetRelationSequence(ctx, qualifiedName)
		if err != nil {
			return nil, err
		}
		ds.Relations[relName].ColumnSequenceMapping = mapping
	}
	return ds, nil
}

// GetReference relations retrieves info about ref relation from QDB
// TODO: unit tests
func (lc *Coordinator) GetReferenceRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) (*rrelation.ReferenceRelation, error) {
	ret, err := lc.qdb.GetReferenceRelation(ctx, relationFQN)
	if err != nil {
		return nil, err
	}
	return rrelation.RefRelationFromDB(ret), nil
}

// GetRelationDistribution retrieves info about distribution attached to relation from QDB
// TODO: unit tests
func (lc *Coordinator) GetRelationDistribution(ctx context.Context, relation *rfqn.RelationFQN) (*distributions.Distribution, error) {
	ret, err := lc.qdb.GetRelationDistribution(ctx, relation)
	if err != nil {
		return nil, err
	}
	ds := distributions.DistributionFromDB(ret)
	for relName := range ds.Relations {
		qualifiedName, err := rfqn.ParseFQN(relName)
		if err != nil {
			return nil, err
		}
		mapping, err := lc.qdb.GetRelationSequence(ctx, qualifiedName)
		if err != nil {
			return nil, err
		}
		ds.Relations[relName].ColumnSequenceMapping = mapping
	}
	return ds, nil
}

func (lc *Coordinator) ListShards(ctx context.Context) ([]*topology.DataShard, error) {
	resp, err := lc.qdb.ListShards(ctx)
	if err != nil {
		return nil, err
	}
	var retShards []*topology.DataShard

	for _, sh := range resp {
		retShards = append(retShards, topology.DataShardFromDB(sh))
	}
	return retShards, nil
}

// TODO unit tests

// GetKeyRange gets key range by id
// GetKeyRange retrieves a key range identified by krId from the LocalCoordinator.
//
// Parameters:
// - ctx (context.Context): the context of the operation.
// - krId (string): the ID of the key range to retrieve.
//
// Returns:
// - *kr.KeyRange: the KeyRange object retrieved.
// - error: an error if the retrieval encounters any issues.
func (lc *Coordinator) GetKeyRange(ctx context.Context, krId string) (*kr.KeyRange, error) {
	krDb, err := lc.qdb.GetKeyRange(ctx, krId)
	if err != nil {
		return nil, err
	}
	ds, err := lc.qdb.GetDistribution(ctx, krDb.DistributionId)
	if err != nil {
		return nil, err
	}
	return kr.KeyRangeFromDB(krDb, ds.ColTypes)
}

// TODO : unit tests

// ListKeyRanges retrieves a list of key ranges associated with the specified distribution from the LocalCoordinator.
//
// Parameters:
// - ctx: the context of the operation.
// - distribution: the distribution to filter the key ranges by.
//
// Returns:
// - []*kr.KeyRange: a slice of KeyRange objects retrieved.
// - error: an error if the retrieval encounters any issues.
func (lc *Coordinator) ListKeyRanges(ctx context.Context, distribution string) ([]*kr.KeyRange, error) {
	keyRanges, err := lc.qdb.ListKeyRanges(ctx, distribution)
	if err != nil {
		return nil, err
	}

	ds, err := lc.qdb.GetDistribution(ctx, distribution)
	if err != nil {
		return nil, err
	}
	krs := make([]*kr.KeyRange, 0, len(keyRanges))
	for _, keyRange := range keyRanges {
		kRange, err := kr.KeyRangeFromDB(keyRange, ds.ColTypes)
		if err != nil {
			return nil, err
		}
		krs = append(krs, kRange)
	}

	return krs, nil
}

// WriteMoveTaskGroup writes the given task group to the coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - taskGroup (*tasks.MoveTaskGroup): the task group to be written to the QDB.
//
// Returns:
// - error: an error if the write operation fails.
func (lc *Coordinator) WriteMoveTaskGroup(ctx context.Context, taskGroup *tasks.MoveTaskGroup) error {
	if err := lc.qdb.WriteMoveTaskGroup(ctx, taskGroup.ID, tasks.TaskGroupToDb(taskGroup), taskGroup.TotalKeys, tasks.MoveTaskToDb(taskGroup.CurrentTask)); err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to write move task group")
		return err
	}
	return nil
}

// UpdateMoveTask writes the given move task to the coordinator's QDB if task already exists
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - task (*tasks.MoveTask): the task to be written to the QDB.
//
// Returns:
// - error: an error if the write operation fails.
func (lc *Coordinator) UpdateMoveTask(ctx context.Context, task *tasks.MoveTask) error {
	return lc.qdb.UpdateMoveTask(ctx, tasks.MoveTaskToDb(task))
}

// DropMoveTaskGroup removes the task group from the local coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
//
// Returns:
// - error: an error if the removal operation fails.
func (lc *Coordinator) DropMoveTaskGroup(ctx context.Context, id string, cascade bool) error {
	taskGroup, err := lc.GetMoveTaskGroup(ctx, id)
	if err != nil {
		return err
	}
	if taskGroup == nil {
		return nil
	}
	if cascade && taskGroup.Issuer != nil && taskGroup.Issuer.Type == tasks.IssuerRedistributeTask {
		return lc.DropRedistributeTask(ctx, taskGroup.Issuer.ID, true)
	}
	task, err := lc.qdb.GetMoveTaskByGroup(ctx, id)
	if err != nil {
		return err
	}
	if task != nil {
		if err := lc.DropMoveTask(ctx, task.ID, cascade); err != nil {
			return err
		}
	}
	return lc.qdb.DropMoveTaskGroup(ctx, id)
}

func (lc *Coordinator) GetMoveTaskGroupBoundsCache(context.Context, string) ([][][]byte, int, error) {
	return nil, 0, ErrNotCoordinator
}

// GetTaskGroupStatus gets the status of the task group from coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - id  (string):          ID of the task group
//
// Returns:
// - *tasks.MoveTaskGroupStatus: the status of the task group
// - error: an error if the removal operation fails.
func (lc *Coordinator) GetTaskGroupStatus(ctx context.Context, id string) (*tasks.MoveTaskGroupStatus, error) {
	status, err := lc.qdb.GetTaskGroupStatus(ctx, id)
	return tasks.MoveTaskGroupStatusFromDb(status), err
}

// GetAllTaskGroupStatuses gets statuses of all task groups from coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
//
// Returns:
// - map[string]*tasks.MoveTaskGroupStatus: the statuses of the task group by ID
// - error: an error if the removal operation fails.
func (lc *Coordinator) GetAllTaskGroupStatuses(ctx context.Context) (map[string]*tasks.MoveTaskGroupStatus, error) {
	statuses, err := lc.qdb.GetAllTaskGroupStatuses(ctx)
	if err != nil {
		return nil, err
	}
	res := make(map[string]*tasks.MoveTaskGroupStatus)
	for id, status := range statuses {
		res[id] = tasks.MoveTaskGroupStatusFromDb(status)
	}
	return res, nil
}

func (lc *Coordinator) ListRedistributeTasks(ctx context.Context) ([]*tasks.RedistributeTask, error) {
	tasksDb, err := lc.qdb.ListRedistributeTasks(ctx)
	if err != nil {
		return nil, err
	}
	res := make([]*tasks.RedistributeTask, len(tasksDb))
	for i, taskDb := range tasksDb {
		taskGroupId, err := lc.qdb.GetRedistributeTaskTaskGroupId(ctx, taskDb.ID)
		if err != nil {
			return nil, err
		}
		taskGroup, err := lc.GetMoveTaskGroup(ctx, taskGroupId)
		if err != nil {
			return nil, err
		}
		res[i] = tasks.RedistributeTaskFromDB(taskDb, taskGroup)
	}
	return res, nil
}

func (lc *Coordinator) DropRedistributeTask(ctx context.Context, id string, cascade bool) error {
	task, err := lc.qdb.GetRedistributeTask(ctx, id)
	if err != nil {
		return err
	}
	if task == nil {
		return nil
	}
	taskGroupId, err := lc.qdb.GetRedistributeTaskTaskGroupId(ctx, task.ID)
	if err != nil {
		return err
	}
	if taskGroup, err := lc.GetMoveTaskGroup(ctx, taskGroupId); err != nil {
		return err
	} else if taskGroup != nil && !cascade {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "%w", spqrerror.RedistributeTaskDependentObjectError{}).Detail(fmt.Sprintf("redistribute task id: \"%s\", move task group id: \"%s\"", id, taskGroupId)).Hint("Use DROP ... CASCADE to drop task group automatically")
	}

	// TODO use meta transactions
	if err := lc.DropMoveTaskGroup(ctx, taskGroupId, false); err != nil {
		return err
	}
	return lc.qdb.DropRedistributeTask(ctx, task)
}

// TODO : unit tests

// ListDistributions retrieves a list of distributions from the local coordinator's QDB.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
//
// Returns:
// - []*distributions.Distribution: a slice of distributions.Distribution objects representing the retrieved distributions.
// - error: an error if the retrieval operation fails.
func (lc *Coordinator) ListDistributions(ctx context.Context) ([]*distributions.Distribution, error) {
	distrs, err := lc.qdb.ListDistributions(ctx)
	if err != nil {
		return nil, err
	}
	res := make([]*distributions.Distribution, 0)
	for _, ds := range distrs {
		ret := distributions.DistributionFromDB(ds)
		for relName := range ds.Relations {
			relationFQN, err := rfqn.ParseFQN(relName)
			if err != nil {
				return nil, err
			}
			mapping, err := lc.qdb.GetRelationSequence(ctx, relationFQN)
			if err != nil {
				return nil, err
			}
			ret.Relations[relName].ColumnSequenceMapping = mapping
		}
		res = append(res, ret)
	}
	return res, nil
}

func (lc *Coordinator) CreateDistribution(ctx context.Context, ds *distributions.Distribution) error {
	if len(ds.ColTypes) == 0 && ds.Id != distributions.REPLICATED {
		return fmt.Errorf("empty distributions are disallowed")
	}
	stmts := make([]qdb.QdbStatement, 0)
	for _, rel := range ds.Relations {
		for colName, SeqName := range rel.ColumnSequenceMapping {
			createSeqStmts, err := lc.qdb.CreateSequence(ctx, SeqName, 0)
			if err != nil {
				return err
			}
			qualifiedName := rel.QualifiedName()
			seqAttachStmts, err := lc.qdb.AlterSequenceAttach(ctx, SeqName, &qualifiedName, colName)
			if err != nil {
				return err
			}
			stmts = append(stmts, createSeqStmts...)
			stmts = append(stmts, seqAttachStmts...)
		}
	}
	createDistrStmts, err := lc.qdb.CreateDistribution(ctx, distributions.DistributionToDB(ds))
	if err != nil {
		return err
	}
	stmts = append(stmts, createDistrStmts...)
	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

// TODO : unit tests

// AlterDistributionDetach alters the distribution by detaching a specific distributed relation.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - id (string): the ID of the distribution to be altered.
// - relationFQN (string): the name of the distributed relation to be detached.
//
// Returns:
// - error: an error if the alteration operation fails.
func (lc *Coordinator) AlterDistributionDetach(ctx context.Context, id string, relationFQN *rfqn.RelationFQN) error {
	ds, err := lc.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	rel, ok := ds.Relations[relationFQN.RelationName]
	if !ok {
		return fmt.Errorf("relation \"%s\" not found in distribution \"%s\"", relationFQN.RelationName, ds.Id)
	}
	if len(rel.UniqueIndexesByColumn) > 0 {
		return fmt.Errorf("cannot detach relation \"%s\" because there are unique indexes depending on it\nHINT: Use DROP ... CASCADE to drop unique indexes automatically", relationFQN.RelationName)
	}
	stmts, err := lc.qdb.AlterDistributionDetach(ctx, id, relationFQN)
	if err != nil {
		return err
	}
	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

// ShareKeyRange shares a key range with the LocalCoordinator.
//
// Parameters:
// - id (string): The ID of the key range to be shared.
//
// Returns:
// - error: An error indicating the sharing status.
func (lc *Coordinator) ShareKeyRange(id string) error {
	return lc.qdb.ShareKeyRange(id)
}

// CreateKeyRange creates a new key range in the LocalCoordinator.
//
// Parameters:
// - ctx (context.Context): The context of the operation.
// - kr (*kr.KeyRange): The key range object to be created.
//
// Returns:
// - []qdb.QdbStatement: qdb statements to apply changes
// - error: An error if the creation encounters any issues.
func (lc *Coordinator) CreateKeyRange(ctx context.Context, kr *kr.KeyRange) error {
	if err := meta.ValidateKeyRangeForCreate(ctx, lc, kr); err != nil {
		return err
	}
	ops, err := lc.qdb.CreateKeyRange(ctx, kr.ToDB())
	if err != nil {
		return err
	}
	return lc.qdb.ExecNoTransaction(ctx, ops)
}

// UpdateKeyRange creates a new key range in the LocalCoordinator.
//
// Parameters:
// - ctx (context.Context): The context of the operation.
// - kr (*kr.KeyRange): The key range object to be created.
//
// Returns:
// - []qdb.QdbStatement: qdb statements to apply changes
// - error: An error if the creation encounters any issues.
func (lc *Coordinator) UpdateKeyRange(ctx context.Context, kr *kr.KeyRange) ([]qdb.QdbStatement, error) {
	return lc.qdb.UpdateKeyRange(ctx, kr.ToDB())
}

// TODO : unit tests

// LockKeyRange locks a key range identified by krid and returns the corresponding KeyRange object.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - keyRangeID (string): the ID of the key range to lock.
//
// Returns:
// - *kr.KeyRange: the locked KeyRange object.
// - error: an error if the lock operation encounters any issues.
func (lc *Coordinator) LockKeyRange(ctx context.Context, keyRangeID string) (*kr.KeyRange, error) {
	keyRangeDB, err := lc.qdb.LockKeyRange(ctx, keyRangeID)
	if err != nil {
		return nil, err
	}
	ds, err := lc.qdb.GetDistribution(ctx, keyRangeDB.DistributionId)
	if err != nil {
		_ = lc.UnlockKeyRange(ctx, keyRangeID)
		return nil, err
	}

	return kr.KeyRangeFromDB(keyRangeDB, ds.ColTypes)
}

// TODO : unit tests

// LockKeyRangeOps acquires operation lock for key range identified by krid and returns the corresponding KeyRange object.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - keyRangeID (string): the ID of the key range to lock.
//
// Returns:
// - *kr.KeyRange: the locked KeyRange object.
// - error: an error if the lock operation encounters any issues.
func (lc *Coordinator) LockKeyRangeOps(ctx context.Context, keyRangeID string) (*kr.KeyRange, error) {
	keyRangeDB, err := lc.qdb.LockKeyRangeOps(ctx, keyRangeID)
	if err != nil {
		return nil, err
	}
	ds, err := lc.qdb.GetDistribution(ctx, keyRangeDB.DistributionId)
	if err != nil {
		_ = lc.releaseKeyRangeOps(ctx, keyRangeID)
		return nil, err
	}

	return kr.KeyRangeFromDB(keyRangeDB, ds.ColTypes)
}

// TODO : unit tests

// UnlockKeyRange unlocks a key range identified by krid.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - keyRangeID (string): the ID of the key range to lock.
//
// Returns:
// - error: an error if the unlock operation encounters any issues.
func (lc *Coordinator) UnlockKeyRange(ctx context.Context, keyRangeID string) error {
	return retry.Do(ctx, retry.NewFibonacci(meta.LockRetryStep),
		func(ctx context.Context) error {
			return lc.qdb.UnlockKeyRange(ctx, keyRangeID)
		})
}

// TODO : unit tests

// UnlockKeyRangeOps releases the operation lock for key range identified by krid.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - keyRangeID (string): the ID of the key range to lock.
//
// Returns:
// - error: an error if the unlock operation encounters any issues.
func (lc *Coordinator) UnlockKeyRangeOps(ctx context.Context, keyRangeID string) error {
	return retry.Do(ctx, retry.NewFibonacci(meta.LockRetryStep),
		func(ctx context.Context) error {
			return lc.qdb.UnlockKeyRangeOps(ctx, keyRangeID)
		})
}

// releaseKeyRangeOps unlocks even if the caller is gone, but then doesn't wait forever.
// Without etcd the lock expires with its lease.
func (lc *Coordinator) releaseKeyRangeOps(ctx context.Context, keyRangeID string) error {
	unlockCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	defer context.AfterFunc(ctx, func() {
		time.AfterFunc(2*qdb.KeyRangeOpLockLeaseTTL*time.Second, cancel)
	})()
	return lc.UnlockKeyRangeOps(unlockCtx, keyRangeID)
}

// TODO : unit tests

// AlterDistributionAttach alters the distribution by attaching additional distributed relations.
//
// Parameters:
// - ctx (context.Context): the context.Context object for managing the request's lifetime.
// - id (string): the ID of the distribution to be altered.
// - rels ([]*distributions.DistributedRelation): the slice of distributions.DistributedRelation objects representing the relations to be attached.
//
// Returns:
// - error: an error if the alteration operation fails.
func (lc *Coordinator) AlterDistributionAttach(ctx context.Context, id string, rels []*distributions.DistributedRelation) error {
	ds, err := lc.qdb.GetDistribution(ctx, id)
	if err != nil {
		return err
	}

	dRels := []*qdb.DistributedRelation{}
	for _, r := range rels {
		if !r.ReplicatedRelation && len(r.DistributionKey) != len(ds.ColTypes) {
			return fmt.Errorf("cannot attach relation %v to distribution %v: number of column mismatch", r.Relation, ds.ID)
		}
		if err := distributions.CheckRelationKeys(ds, r); err != nil {
			return err
		}
		if !r.ReplicatedRelation && len(r.ColumnSequenceMapping) > 0 {
			return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "sequence are supported for replicated relations only")
		}
		dRels = append(dRels, distributions.DistributedRelationToDB(r))
	}

	err = lc.qdb.AlterDistributionAttach(ctx, id, dRels)
	if err != nil {
		return err
	}

	return nil
}

// TODO : unit tests

// Unite merges two key ranges identified by req.BaseKeyRangeId and req.AppendageKeyRangeId into a single key range.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - req (*kr.UniteKeyRange): a pointer to a UniteKeyRange object containing the necessary information for the unite operation.
//
// Returns:
// - error: an error if the unite operation encounters any issues.
func (lc *Coordinator) Unite(ctx context.Context, uniteKeyRange *kr.UniteKeyRange) error {
	spqrlog.Zero.Debug().Str("base id", uniteKeyRange.BaseKeyRangeID).Str("appendage id", uniteKeyRange.AppendageKeyRangeID).Msg("unite key ranges")
	// TODO: wrap in retries and move to meta
	opsLockCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	krBase, err := lc.LockKeyRangeOps(opsLockCtx, uniteKeyRange.BaseKeyRangeID)
	if err != nil {
		return err
	}
	defer func() {
		_ = lc.UnlockKeyRangeOps(ctx, uniteKeyRange.BaseKeyRangeID)
	}()
	if krBase.IsLocked {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to unite key ranges: key range \"%s\" is locked", uniteKeyRange.BaseKeyRangeID)
	}

	ds, err := lc.qdb.GetDistribution(ctx, krBase.Distribution)
	if err != nil {
		return err
	}

	krAppendage, err := lc.LockKeyRangeOps(opsLockCtx, uniteKeyRange.AppendageKeyRangeID)
	if err != nil {
		return err
	}
	defer func() {
		_ = lc.UnlockKeyRangeOps(ctx, uniteKeyRange.AppendageKeyRangeID)
	}()

	if krAppendage.IsLocked {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to unite key ranges: key range \"%s\" is locked", uniteKeyRange.AppendageKeyRangeID)
	}

	if krBase.ShardID != krAppendage.ShardID {
		return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "failed to unite key ranges routing different shards")
	}
	if krBase.Distribution != krAppendage.Distribution {
		return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "failed to unite key ranges of different distributions")
	}
	krLeft, krRight := krBase, krAppendage
	if kr.CmpRangesLess(krRight.LowerBound, krLeft.LowerBound, ds.ColTypes) {
		krLeft, krRight = krRight, krLeft
	}

	krs, err := lc.ListKeyRanges(ctx, ds.ID)
	if err != nil {
		return err
	}
	for _, kRange := range krs {
		if kRange.ID != krLeft.ID &&
			kRange.ID != krRight.ID &&
			kr.CmpRangesLessEqual(krLeft.LowerBound, kRange.LowerBound, ds.ColTypes) &&
			kr.CmpRangesLessEqual(kRange.LowerBound, krRight.LowerBound, ds.ColTypes) {
			return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "failed to unite non-adjacent key ranges")
		}
	}

	tranMngr := meta.NewTranEntityManager(lc)
	if err := tranMngr.DropKeyRange(ctx, krAppendage.ID); err != nil {
		return err
	}

	if krLeft.ID != krBase.ID {
		krBase.LowerBound = krAppendage.LowerBound
	}
	// TODO: move check to meta layer
	if err := meta.ValidateKeyRangeForModify(ctx, tranMngr, krBase); err != nil {
		return err
	}
	if err := tranMngr.UpdateKeyRange(ctx, krBase, ds.ColTypes); err != nil {
		return err
	}
	if err := tranMngr.ExecNoTran(ctx); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "failed to exec transaction: %s", err)
	}
	return nil
}

// Caller should lock key range
// TODO : unit tests

// Split splits an existing key range identified by req.SourceID into two new key ranges.
//
// Parameters:
// - ctx (context.Context): The context.Context object for managing the request's lifetime.
// - req (*kr.SplitKeyRange): a pointer to a SplitKeyRange object containing the necessary information for the split operation.
//
// Returns:
// - error: an error if the split operation encounters any issues.
func (lc *Coordinator) Split(ctx context.Context, req *kr.SplitKeyRange) error {
	return lc.SplitWithShardMeta(ctx, req, false)
}

// SplitWithShardMeta splits a key range. With updateShard set, it adds the new key range
// to the metadata table on the shard before the split is committed to QDB.
func (lc *Coordinator) SplitWithShardMeta(ctx context.Context, req *kr.SplitKeyRange, updateShard bool) error {
	spqrlog.Zero.Debug().
		Str("krid", req.KeyRangeID).
		Interface("bound", req.Bound).
		Str("source-id", req.SourceID).
		Msg("split request is")

	if kRange, err := lc.GetKeyRange(ctx, req.KeyRangeID); err == nil {
		ds, err := lc.qdb.GetDistribution(ctx, kRange.Distribution)
		if err != nil {
			return err
		}

		var reqRange *kr.KeyRange
		var cmpRange *kr.KeyRange
		if req.SplitLeft {
			sourceKr, err := lc.GetKeyRange(ctx, req.SourceID)
			if err != nil {
				return err
			}
			cmpRange = sourceKr
			reqRange, err = kr.KeyRangeFromBytes(req.Bound, ds.ColTypes)
			if err != nil {
				return err
			}
		} else {
			cmpRange = kRange
			reqRange, err = kr.KeyRangeFromBytes(req.Bound, ds.ColTypes)
			if err != nil {
				return err
			}
		}
		if kr.CmpRangesEqual(cmpRange.LowerBound, reqRange.LowerBound, ds.ColTypes) {
			// already split, only make sure that the shard knows the key range
			if updateShard {
				return CreateKeyRangeMetaOnShard(ctx, kRange.ShardID, req.KeyRangeID)
			}
			return nil
		}
		return spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "key range %v already present in qdb", req.KeyRangeID)
	}

	opsLockCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	krOld, err := lc.LockKeyRangeOps(opsLockCtx, req.SourceID)
	if err != nil {
		return err
	}
	defer func() {
		if err := lc.releaseKeyRangeOps(ctx, req.SourceID); err != nil {
			spqrlog.Zero.Error().Err(err).Msg("failed to unlock key range in Split")
		}
	}()

	if krOld.IsLocked {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to split key range: key range \"%s\" is locked", krOld.ID)
	}

	ds, err := lc.qdb.GetDistribution(ctx, krOld.Distribution)

	if err != nil {
		return err
	}

	eph, err := kr.KeyRangeFromBytes(req.Bound, ds.ColTypes)
	if err != nil {
		return err
	}

	if kr.CmpRangesEqual(krOld.LowerBound, eph.LowerBound, ds.ColTypes) {
		return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "failed to split because bound equals lower of the key range")
	}

	if kr.CmpRangesLess(eph.LowerBound, krOld.LowerBound, ds.ColTypes) {
		return spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "failed to split because bound is out of key range")
	}

	krs, err := lc.ListKeyRanges(ctx, ds.ID)
	if err != nil {
		return err
	}
	for _, kRange := range krs {
		if kr.CmpRangesLess(krOld.LowerBound, kRange.LowerBound, ds.ColTypes) && kr.CmpRangesLessEqual(kRange.LowerBound, eph.LowerBound, ds.ColTypes) {
			return spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "failed to split because bound intersects with \"%s\" key range", kRange.ID)
		}
	}

	krTemp, err := kr.KeyRangeFromDB(
		&qdb.KeyRange{
			// fix multidim case
			LowerBound:     req.Bound,
			KeyRangeID:     uuid.NewString(),
			ShardID:        krOld.ShardID,
			DistributionId: krOld.Distribution,
		},
		ds.ColTypes,
	)
	if err != nil {
		return err
	}

	if err := meta.ValidateKeyRangeForCreate(ctx, lc, krTemp); err != nil {
		return err
	}

	if updateShard {
		if err := CreateKeyRangeMetaOnShard(ctx, krOld.ShardID, req.KeyRangeID); err != nil {
			return err
		}
	}

	if req.SplitLeft {
		krTemp.ID = req.SourceID
		krOld.ID = req.KeyRangeID
		krOld.IsLocked = false
		createOps, err := lc.qdb.CreateKeyRange(ctx, krOld.ToDB())
		if err != nil {
			return err
		}
		updateOps, err := lc.qdb.UpdateKeyRange(ctx, krTemp.ToDB())
		if err != nil {
			return err
		}

		if err := lc.qdb.ExecNoTransaction(ctx, append(createOps, updateOps...)); err != nil {
			return err
		}
	} else {
		krTemp.ID = req.KeyRangeID
		err = lc.CreateKeyRange(ctx, krTemp)
		if err != nil {
			return spqrerror.Wrap(err, spqrerror.SPQR_UNEXPECTED, "could not create new key range in right key range split: %w", err)
		}
	}
	return nil
}

func (lc *Coordinator) ListSequences(ctx context.Context) ([]string, error) {
	return lc.qdb.ListSequences(ctx)
}

func (lc *Coordinator) ListRelationSequences(ctx context.Context, rel *rfqn.RelationFQN) (map[string]string, error) {
	return lc.qdb.GetRelationSequence(ctx, rel)
}

func (lc *Coordinator) GetSequenceRelations(ctx context.Context, seqName string) ([]*rfqn.RelationFQN, error) {
	return lc.qdb.GetSequenceRelations(ctx, seqName)
}

func (lc *Coordinator) AlterSequenceDetachRelation(ctx context.Context, rel *rfqn.RelationFQN) error {
	stmts, err := lc.qdb.AlterSequenceDetachRelation(ctx, rel)
	if err != nil {
		return err
	}
	return lc.qdb.ExecNoTransaction(ctx, stmts)
}

func (lc *Coordinator) ExecNoTran(ctx context.Context, chunk *mtran.MetaTransactionChunk) error {
	qdbStatements, err := transactionChunkToQdbStatements(ctx, lc, chunk)
	if err != nil {
		return err
	}
	if err := lc.qdb.ExecNoTransaction(ctx, qdbStatements); err != nil {
		return err
	}

	return UpdateKeyRangeMeta(ctx, chunk.GossipRequests)
}

func (lc *Coordinator) CommitTran(ctx context.Context, transaction *mtran.MetaTransaction) error {
	qdbStatements, err := transactionChunkToQdbStatements(ctx, lc, transaction.Operations)
	if err != nil {
		return err
	}
	qdbTran := qdb.NewTransactionWithCmd(transaction.TransactionId, qdbStatements)
	if err := lc.qdb.CommitTransaction(ctx, qdbTran); err != nil {
		return err
	}

	return UpdateKeyRangeMeta(ctx, transaction.Operations.GossipRequests)
}

func (lc *Coordinator) BeginTran(ctx context.Context) (*mtran.MetaTransaction, error) {
	if qdbTran, err := qdb.NewTransaction(); err != nil {
		return nil, err
	} else {
		if err := lc.qdb.BeginTransaction(ctx, qdbTran); err != nil {
			return nil, err
		}
		return mtran.NewMetaTransaction(*qdbTran), nil
	}
}

func (lc *Coordinator) GetTxnBatchSize() uint16 {
	return lc.maxTxnBatch
}

func (lc *Coordinator) ApplyXRecords(ctx context.Context, records []*mtran.XRecord) error {
	for _, record := range records {
		if err := meta.ApplyXRecords(ctx, lc, record); err != nil {
			return err
		}
	}

	return nil
}

func (lc *Coordinator) Begin(_ context.Context) error {
	return spqrerror.New(spqrerror.SPQR_NOT_IMPLEMENTED, "not implemented")
}
func (lc *Coordinator) Rollback(_ context.Context) error {
	return spqrerror.New(spqrerror.SPQR_NOT_IMPLEMENTED, "not implemented")
}
func (lc *Coordinator) Commit(_ context.Context) error {
	return spqrerror.New(spqrerror.SPQR_NOT_IMPLEMENTED, "not implemented")
}

// CreateUniqueIndex implements meta.EntityMgr.
func (lc *Coordinator) CreateUniqueIndex(ctx context.Context, dsId string, idx *distributions.UniqueIndex) error {
	ds, err := lc.GetRelationDistribution(ctx, idx.RelationName)
	if err != nil {
		return err
	}
	rel, ok := ds.Relations[idx.RelationName.RelationName]
	if !ok {
		return fmt.Errorf("no relation \"%s\" found in distribution \"%s\"", idx.RelationName.RelationName, ds.Id)
	}

	/* Current implementation restriction. */
	if len(ds.ColTypes) != 1 {
		return fmt.Errorf("unique indexes are supported only for single-column distributions, but %s has %d", ds.Id, len(ds.ColTypes))
	}

	switch ds.ColTypes[0] {
	/* only UUID or hashed types */
	case qdb.ColumnTypeInteger, qdb.ColumnTypeVarchar:
		return fmt.Errorf("unique indexes are not supported non-hashed distribution")
	}

	/* Is this a problem? */
	for _, col := range idx.Columns {
		if _, ok := rel.UniqueIndexesByColumn[col]; ok {
			return fmt.Errorf("unique index for table \"%s\", column \"%s\" already exists", idx.RelationName.String(), col)
		}
	}
	return lc.qdb.CreateUniqueIndex(ctx, distributions.UniqueIndexToDB(dsId, idx))
}

// DropUniqueIndex implements meta.EntityMgr.
func (lc *Coordinator) DropUniqueIndex(ctx context.Context, idxId string) error {
	return lc.qdb.DropUniqueIndex(ctx, idxId)
}

// ListDistributionIndexes implements meta.EntityMgr.
func (lc *Coordinator) ListDistributionIndexes(ctx context.Context, dsId string) (map[string]*distributions.UniqueIndex, error) {
	idxs, err := lc.qdb.ListUniqueIndexes(ctx)
	if err != nil {
		return nil, err
	}
	res := make(map[string]*distributions.UniqueIndex)
	for id, idx := range idxs {
		if idx.DistributionId == dsId {
			res[id] = distributions.UniqueIndexFromDB(idx)
		}
	}
	return res, nil
}

// ListDistributionIndexes implements meta.EntityMgr.
func (lc *Coordinator) ListUniqueIndexes(ctx context.Context) (map[string]*distributions.UniqueIndex, error) {
	idxs, err := lc.qdb.ListUniqueIndexes(ctx)
	if err != nil {
		return nil, err
	}
	res := make(map[string]*distributions.UniqueIndex)
	for id, idx := range idxs {
		res[id] = distributions.UniqueIndexFromDB(idx)
	}
	return res, nil
}

// ListRelationIndexes implements meta.EntityMgr.
func (lc *Coordinator) ListRelationIndexes(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*distributions.UniqueIndex, error) {
	idxs, err := lc.qdb.ListRelationIndexes(ctx, relationFQN)
	if err != nil {
		return nil, err
	}
	res := make(map[string]*distributions.UniqueIndex)
	for id, idx := range idxs {
		res[id] = distributions.UniqueIndexFromDB(idx)
	}
	return res, nil
}

func (lc *Coordinator) SetTwoPhaseTxMetaStorage(ctx context.Context, storage []string) error {
	return lc.qdb.SetTxMetaStorage(ctx, storage)
}

func (lc *Coordinator) GetTwoPhaseTxMetaStorage(ctx context.Context) ([]string, error) {
	return lc.qdb.GetTxMetaStorage(ctx)
}

func (lc *Coordinator) checkShardMigration(ctx context.Context, shard *topology.DataShard) error {
	user := ""
	host := ""
	port := ""
	dbname := ""
	password := ""

	for _, opt := range shard.Options() {
		if opt.Name == "user" {
			user = opt.Arg
		}
		if opt.Name == "host" {
			groups := strings.Split(opt.Arg, ":")
			host = groups[0]
			port = groups[1]
		}
		if opt.Name == "dbname" {
			dbname = opt.Arg
		}
		if opt.Name == "password" {
			password = opt.Arg
		}
	}

	connConfig, err := pgx.ParseConfig(fmt.Sprintf(
		"user=%s host=%s port=%s dbname=%s password=%s",
		user, host, port, dbname, password),
	)
	if err != nil {
		return err
	}
	connConfig.TLSConfig, err = shard.TLS().Init(host)
	if err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()

	distributions, err := lc.ListDistributions(ctx)
	if err != nil {
		return err
	}

	// Check distributed relations exist on shard
	for _, ds := range distributions {
		relations := ds.ListRelations()
		for _, rel := range relations {
			shardColumns, err := listShardColumns(ctx, conn, rel.Relation)
			if err != nil {
				return err
			}

			if len(shardColumns) == 0 {
				return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST,
					"shard is not ready").
					Hint(fmt.Sprintf("relation %s.%s does not exist on shard",
						rel.Relation.GetSchema(), rel.Relation.RelationName,
					))
			}

			key := rel.DistributionKey
			for _, part := range key {
				if _, ok := shardColumns[part.Column]; !ok {
					return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST,
						"shard is not ready").
						Hint(fmt.Sprintf("column %s does not exist in relation %s.%s on shard",
							part.Column, rel.Relation.GetSchema(), rel.Relation.RelationName,
						))
				}
			}
		}
	}

	refRelations, err := lc.ListReferenceRelations(ctx)
	if err != nil {
		return err
	}

	// Check reference relations exist on shard
	for _, refRel := range refRelations {
		shardColumns, err := listShardColumns(ctx, conn, refRel.RelationName)
		if err != nil {
			return err
		}

		if len(shardColumns) == 0 {
			return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST,
				"shard is not ready").
				Hint(fmt.Sprintf("relation %s.%s does not exist on shard",
					refRel.RelationName.GetSchema(), refRel.RelationName.RelationName,
				))
		}
	}

	return nil
}

// Returns map [column_name] = data_type
func listShardColumns(ctx context.Context, conn *pgx.Conn, relation *rfqn.RelationFQN) (map[string]string, error) {
	query := `SELECT column_name, data_type FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2;`

	rows, err := conn.Query(ctx, query, relation.GetSchema(), relation.RelationName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols := make(map[string]string)
	for rows.Next() {
		colName := ""
		dataType := ""
		if err := rows.Scan(&colName, &dataType); err != nil {
			return nil, err
		}
		cols[colName] = dataType
	}

	return cols, nil
}
