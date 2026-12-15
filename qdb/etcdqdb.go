package qdb

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pg-sharding/spqr/coordinator/statistics"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/icp"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/router/rfqn"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/clientv3util"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pg-sharding/spqr/pkg/spqrlog"

	retry "github.com/sethvargo/go-retry"
)

type EtcdQDB struct {
	cli *clientv3.Client
}

var _ XQDB = &EtcdQDB{}

func NewEtcdQDB(addrs []string, maxCallSendMsgSize int) (*EtcdQDB, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints: addrs,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		MaxCallSendMsgSize: maxCallSendMsgSize,
		BackoffWaitBetween: 500 * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}

	spqrlog.Zero.Debug().
		Strs("addresses", addrs).
		Uint("client", spqrlog.GetPointer(cli)).
		Msg("etcdqdb: NewEtcdQDB")

	return &EtcdQDB{
		cli: cli,
	}, nil
}

const (
	keyRangesNamespace                   = "/keyranges/"
	keyRangesMetadataNamespace           = "/key_range_meta/"
	keyRangeOpLockNamespace              = "/key_range_op_lock"
	distributionNamespace                = "/distributions/"
	keyRangeMovesNamespace               = "/krmoves/"
	routersNamespace                     = "/routers/"
	shardsNamespace                      = "/shards/"
	relationMappingNamespace             = "/relation_mappings/"
	taskGroupsNamespace                  = "/move_task_groups/"
	taskGroupStatusesNamespace           = "/task_group_statuses/"
	taskGroupLocksNamespace              = "/task_group_locks/"
	moveTaskNamespace                    = "/move_tasks/"
	redistributeTasksNamespace           = "/redistribute_tasks/"
	redistributeTaskTaskGroupIdNamespace = "/redistribute_task_task_group_id"
	keyRangeRedistributeTasksNamespace   = "/key_range_redistribute_tasks/"
	redistributeTaskLockNamespace        = "/redistribute_task_locks/"
	balancerTaskPath                     = "/balancer_task/"
	transactionNamespace                 = "/transfer_txs/"
	sequenceNamespace                    = "/sequences/"
	referenceRelationsNamespace          = "/reference_relations"
	uniqueIndexesNamespace               = "/unique_indexes"
	columnSequenceMappingNamespace       = "/column_sequence_mappings/"
	lockNamespace                        = "/lock"
	totalKeysNamespace                   = "/total_keys/"
	stopMoveTaskGroupNamespace           = "/stop_move_task_group/"
	moveTaskByGroupNamespace             = "/group_move_tasks/"
	uniqueIndexesByRelationNamespace     = "/relation_unique_indexes"
	twoPhaseTxMetaStoragePath            = "/2pc_meta_storage"

	CoordKeepAliveTTL  = 3
	coordLockKey       = "coordinator_exists"
	sequenceSpace      = "sequence_space"
	transactionRequest = "transaction_request"

	TaskGroupLeaseTTL      = 30 // generous lease
	KeyRangeOpLockLeaseTTL = 5
)

func LockPath(key string) string {
	return path.Join(lockNamespace, key)
}

func keyRangeNodePath(key string) string {
	return path.Join(keyRangesNamespace, key)
}

func keyRangeMetaNodePath(id string) string {
	return path.Join(keyRangesMetadataNamespace, id)
}

func keyRangeOpLockNodePath(id string) string {
	return path.Join(keyRangeOpLockNamespace, id)
}

func routerNodePath(key string) string {
	return path.Join(routersNamespace, key)
}

func shardNodePath(key string) string {
	return path.Join(shardsNamespace, key)
}

func distributionNodePath(key string) string {
	return path.Join(distributionNamespace, key)
}

func referenceRelationNodePath(relation *rfqn.RelationFQN) string {
	return path.Join(referenceRelationsNamespace, relation.RelationName)
}

func uniqueIndexNodePath(key string) string {
	return path.Join(uniqueIndexesNamespace, key)
}

func relationMappingNodePath(relation *rfqn.RelationFQN) string {
	return path.Join(relationMappingNamespace, relation.RelationName)
}

func relationMappingNodePathV2(relation *rfqn.RelationFQN) string {
	return path.Join(relationMappingNamespace, relation.String())
}

func keyRangeMovesNodePath(key string) string {
	return path.Join(keyRangeMovesNamespace, key)
}

func transferTxNodePath(key string) string {
	return path.Join(transactionNamespace, key)
}

func sequenceNodePath(key string) string {
	return path.Join(sequenceNamespace, key)
}

func relationSequenceMappingNodePath(relation *rfqn.RelationFQN) string {
	/* XXX: migrate here */
	return path.Join(columnSequenceMappingNamespace, relation.RelationName) + "/"
}

func columnSequenceMappingNodePath(relation *rfqn.RelationFQN, colName string) string {
	return path.Join(columnSequenceMappingNamespace, relation.RelationName, colName)
}

func taskGroupNodePath(id string) string {
	return path.Join(taskGroupsNamespace, id)
}

func taskGroupStatusNodePath(id string) string {
	return path.Join(taskGroupStatusesNamespace, id)
}

func taskGroupLockNodePath(id string) string {
	return path.Join(taskGroupLocksNamespace, id)
}

func totalKeysNodePath(id string) string {
	return path.Join(totalKeysNamespace, id)
}

func exactMatchedKVs(resp *clientv3.GetResponse, key string) []*mvccpb.KeyValue {
	if len(resp.Kvs) == 0 {
		return nil
	}

	matches := make([]*mvccpb.KeyValue, 0, 1)
	for _, kv := range resp.Kvs {
		if string(kv.Key) == key {
			matches = append(matches, kv)
		}
	}
	return matches
}

func taskGroupStopFlagNodePath(id string) string {
	return path.Join(stopMoveTaskGroupNamespace, id)
}

func moveTaskNodePath(id string) string {
	return path.Join(moveTaskNamespace, id)
}

func moveTaskByGroupNodePath(taskGroupID string) string {
	return path.Join(moveTaskByGroupNamespace, taskGroupID)
}

func redistributeTaskNodePath(id string) string {
	return path.Join(redistributeTasksNamespace, id)
}

func redistributeTaskTaskGroupIdNodePath(id string) string {
	return path.Join(redistributeTaskTaskGroupIdNamespace, id)
}

func keyRangeRedistributeTaskNodePath(id string) string {
	return path.Join(keyRangeRedistributeTasksNamespace, id)
}

func redistributeTaskLockNodePath(id string) string {
	return path.Join(redistributeTaskLockNamespace, id)
}

func keyRangeLockNamespace() string {
	return path.Join(lockNamespace, keyRangesNamespace)
}

func uniqueIndexesByRelationNodePath(relation *rfqn.RelationFQN) string {
	return path.Join(uniqueIndexesByRelationNamespace, relation.String())
}

func (q *EtcdQDB) Client() *clientv3.Client {
	return q.cli
}

func (q *EtcdQDB) Snapshot() XQDB {
	return q
}

// ==============================================================================
//                                 KEY RANGES
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) CreateKeyRange(_ context.Context, keyRange *KeyRange) ([]QdbStatement, error) {
	spqrlog.Zero.Debug().
		Interface("key-range", keyRange).
		Msg("etcdqdb: add key range")

	t := time.Now()

	rawKeyRange, err := json.Marshal(keyRangeToInternal(keyRange))
	if err != nil {
		return nil, err
	}
<<<<<<< HEAD
=======
	respKR := make([]QdbStatement, 2, 3)
	resp, err := NewQdbStatement(CmdPut, keyRangeNodePath(keyRange.KeyRangeID), string(rawKeyRange))
	if err != nil {
		return nil, err
	}
	resp.onConflict = spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "key range %v already present in qdb", keyRange.KeyRangeID)
	respKR[0] = *resp

>>>>>>> a1916ac4d (move)
	meta, err := json.Marshal(KeyRangeMeta{Version: 1, UpdatedAt: time.Now(), ModifiedBy: "etcdqdb_create"})
	if err != nil {
		return nil, fmt.Errorf("failed to create key range: failed to marshal metadata: %s", err)
	}

	respKR := make([]QdbStatement, 2, 3)
	respKR[0] = NewQdbStatement(CmdPut, keyRangeNodePath(keyRange.KeyRangeID), string(rawKeyRange)).
		WithCondition(ConditionKeyAbsent, keyRangeNodePath(keyRange.KeyRangeID), "", fmt.Sprintf("key range \"%s\"", keyRange.KeyRangeID))
	respKR[1] = NewQdbStatement(CmdPut, keyRangeMetaNodePath(keyRange.KeyRangeID), string(meta))

	if keyRange.Locked {
		respKR = append(respKR, NewQdbStatement(CmdPut, LockPath(keyRange.KeyRangeID), string(rawKeyRange)))
	}

	spqrlog.Zero.Debug().
		Msg("etcdqdb: put key range to qdb")

	statistics.RecordQDBOperation("CreateKeyRange", time.Since(t))
	return respKR, nil
}

// TODO : unit tests
func (q *EtcdQDB) fetchKeyRange(ctx context.Context, id string) (*KeyRange, error) {
	spqrlog.Zero.Debug().
		Interface("id", id).
		Msg("etcdqdb: fetch key range")

	krNodePath := keyRangeNodePath(id)
	resp, err := q.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(krNodePath), "!=", 0)).
		Then(clientv3.OpGet(krNodePath), clientv3.OpGet(LockPath(krNodePath)), clientv3.OpGet(keyRangeMetaNodePath(id))).
		Commit()

	if err != nil {
		return nil, spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "failed to fetch key range at \"%s\": failed to commit transaction: %s", krNodePath, err)
	}
	if !resp.Succeeded {
		return nil, spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "no key range found at %v", krNodePath)
	}
	if len(resp.Responses) != 3 {
		return nil, fmt.Errorf("failed to fetch key range at \"%s\": unexpected etcd response count %d", krNodePath, len(resp.Responses))
	}
	return q.parseKeyRange(resp.Responses[0], resp.Responses[1], resp.Responses[2])
}

// TODO : unit tests
func (q *EtcdQDB) GetKeyRange(ctx context.Context, id string) (*KeyRange, error) {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: get key range")

	t := time.Now()

	kRange, err := q.fetchKeyRange(ctx, id)

	spqrlog.Zero.Debug().
		Interface("ret", kRange).
		Msg("etcdqdb: get key range")
	statistics.RecordQDBOperation("GetKeyRange", time.Since(t))
	return kRange, err
}

// TODO : unit tests
func (q *EtcdQDB) UpdateKeyRange(_ context.Context, keyRange *KeyRange) ([]QdbStatement, error) {
	spqrlog.Zero.Debug().
		Interface("key-range", keyRange).
		Msg("etcdqdb: update key range")

	rawKeyRange, err := json.Marshal(keyRangeToInternal(keyRange))
	if err != nil {
		return nil, err
	}
	meta, err := json.Marshal(KeyRangeMeta{Version: keyRange.Version + 1, UpdatedAt: time.Now(), ModifiedBy: "etcdqdb_update"})
	if err != nil {
		return nil, fmt.Errorf("failed to update key range: failed to marshal metadata: %s", err)
	}
	respKR := []QdbStatement{
		NewQdbStatement(CmdPut, keyRangeNodePath(keyRange.KeyRangeID), string(rawKeyRange)).
			WithCondition(ConditionKeyPresent, keyRangeNodePath(keyRange.KeyRangeID), "", fmt.Sprintf("key range \"%s\"", keyRange.KeyRangeID)),
		NewQdbStatement(CmdPut, keyRangeMetaNodePath(keyRange.KeyRangeID), string(meta)),
	}
	spqrlog.Zero.Debug().
		Msg("etcdqdb: put key range to qdb")
	return respKR, nil
}

// TODO : unit tests
func (q *EtcdQDB) DropKeyRangeAll(ctx context.Context) error {
	spqrlog.Zero.Debug().Msg("etcdqdb: drop all key ranges")

	resp, err := q.cli.Txn(ctx).Then(
		clientv3.OpDelete(keyRangesNamespace, clientv3.WithPrefix()),
		clientv3.OpDelete(keyRangeLockNamespace()+"/", clientv3.WithPrefix()),
	).Commit()
	if err != nil {
		return err
	}

	spqrlog.Zero.Debug().
		Interface("response", resp).
		Msg("etcdqdb: got delete with prefix reps")

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) DropKeyRange(_ context.Context, id string) ([]QdbStatement, error) {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: drop key range")

	resp := []QdbStatement{
		NewQdbStatement(CmdDelete, keyRangeNodePath(id), "").
			WithCondition(ConditionKeyPresent, keyRangeNodePath(id), "", fmt.Sprintf("key range \"%s\"", id)),
		NewQdbStatement(CmdDelete, keyRangeMetaNodePath(id), ""), // TODO: update to INT_MAX instead of deleting
		NewQdbStatement(CmdDelete, LockPath(keyRangeNodePath(id)), ""),
	}

	return resp, nil
}

// TODO : unit tests
func (q *EtcdQDB) ListKeyRanges(ctx context.Context, distribution string) ([]*KeyRange, error) {
	spqrlog.Zero.Debug().
		Str("distribution", distribution).
		Msg("etcdqdb: list key ranges")

	allKrs, err := q.ListAllKeyRanges(ctx)
	if err != nil {
		return nil, err
	}
	t := time.Now()

	keyRanges := make([]*KeyRange, 0, len(allKrs))

	for i := range allKrs {
		if allKrs[i].DistributionId == distribution {
			keyRanges = append(keyRanges, allKrs[i])
		}
	}

	spqrlog.Zero.Debug().
		Str("distribution", distribution).
		Int("key ranges count", len(keyRanges)).
		Msg("etcdqdb: list key ranges")

	statistics.RecordQDBOperation("ListKeyRanges", time.Since(t))
	return keyRanges, nil
}

// TODO : unit tests
func (q *EtcdQDB) ListAllKeyRanges(ctx context.Context) ([]*KeyRange, error) {

	t := time.Now()

	resp, err := q.cli.Txn(ctx).Then(clientv3.OpGet(keyRangesNamespace, clientv3.WithPrefix()), clientv3.OpGet(keyRangeLockNamespace(), clientv3.WithPrefix()), clientv3.OpGet(keyRangesMetadataNamespace, clientv3.WithPrefix())).Commit()
	if err != nil {
		return nil, err
	}
	if len(resp.Responses) != 3 {
		return nil, fmt.Errorf("failed to list key ranges: unexpected txn response number %d", len(resp.Responses))
	}
	krDbs := resp.Responses[0].GetResponseRange().Kvs
	locks := make(map[string]bool)
	for _, kv := range resp.Responses[1].GetResponseRange().Kvs {
		id := string(kv.Key[len(keyRangeLockNamespace())+1:])
		locks[id] = string(kv.Value) == "locked"
		spqrlog.Zero.Trace().Str("key", string(kv.Key)).Str("id", id).Str("value", string(kv.Value)).Msg("acquire lock")
	}

	versions := make(map[string]int)
	for _, kv := range resp.Responses[2].GetResponseRange().Kvs {
		id := strings.TrimPrefix(string(kv.Key), keyRangesMetadataNamespace)
		meta := &KeyRangeMeta{}
		if err := json.Unmarshal(kv.Value, &meta); err != nil {
			return nil, err
		}
		versions[id] = meta.Version
	}

	keyRanges := make([]*KeyRange, 0, len(krDbs))

	for _, e := range krDbs {
		var kRange *internalKeyRange
		if err := json.Unmarshal(e.Value, &kRange); err != nil {
			return nil, err
		}

		krLocked := false
		v, ok := locks[kRange.KeyRangeID]
		if ok {
			krLocked = v
		}
		version := 0
		ver, ok := versions[kRange.KeyRangeID]
		if ok {
			version = ver
		}
		keyRanges = append(keyRanges, keyRangeFromInternal(kRange, krLocked, version))
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: list all key ranges")

	statistics.RecordQDBOperation("ListAllKeyRanges", time.Since(t))
	return keyRanges, nil
}

func (q *EtcdQDB) internalNoWaitLockKeyRange(ctx context.Context, keyRangeId string) (*KeyRange, error) {
	resp, err := q.cli.Txn(ctx).
		If(
			//check exists key range lock
			clientv3.Compare(clientv3.Version(LockPath(keyRangeNodePath(keyRangeId))), "=", 0),
			//check exists key range
			clientv3.Compare(clientv3.Version(keyRangeNodePath(keyRangeId)), ">", 0),
		).
		Then(
			clientv3.OpPut(LockPath(keyRangeNodePath(keyRangeId)), "locked"),
			clientv3.OpGet(keyRangeNodePath(keyRangeId)),
			clientv3.OpGet(keyRangeMetaNodePath(keyRangeId)),
		).
		Else(
			clientv3.OpGet(LockPath(keyRangeNodePath(keyRangeId)), clientv3.WithCountOnly()),
			clientv3.OpGet(keyRangeNodePath(keyRangeId), clientv3.WithCountOnly()),
		).
		Commit()
	if err != nil {
		return nil, err
	}
	if !resp.Succeeded {
		if len(resp.Responses) != 2 {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "etcd lock '%s' response parts insufficient count=%d",
				keyRangeId, len(resp.Responses))
		}
		if resp.Responses[1].GetResponseRange().Count == 0 {
			return nil, spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "cant't lock non existent key range %v", keyRangeId)
		}
		spqrlog.Zero.Debug().
			Str("id", keyRangeId).
			Str("key range id", keyRangeId).
			Str("response first key", resp.Responses[0].String()).
			Str("response second key", resp.Responses[1].String()).
			Msg("unsuccessful lock")

		return nil, retry.RetryableError(
			spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "key range is locked").Detail(fmt.Sprintf("Key range id is \"%v\"", keyRangeId)))
	} else {
		if len(resp.Responses) != 3 {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "etcd lock '%s' response parts insufficient count=%d",
				keyRangeId, len(resp.Responses))
		} else {
			keyRange, err := q.parseKeyRange(resp.Responses[1], nil, resp.Responses[2])
			if err != nil {
				return nil, err
			}
			statistics.LockStats.RecordLockKeyRange(keyRangeId, time.Now())
			return keyRange, nil
		}
	}
}

func (q *EtcdQDB) parseKeyRange(keyRangeResp, lockResp, metaResp *etcdserverpb.ResponseOp) (*KeyRange, error) {
	kRange := &internalKeyRange{}
	if err := json.Unmarshal(keyRangeResp.GetResponseRange().Kvs[0].Value, &kRange); err != nil {
		return nil, err
	}
	isLocked := lockResp != nil && lockResp.GetResponseRange().Count > 0 && string(lockResp.GetResponseRange().Kvs[0].Value) == "locked"

	version := 0
	if metaResp.GetResponseRange().Count > 0 {
		var meta *KeyRangeMeta
		if err := json.Unmarshal(metaResp.GetResponseRange().Kvs[0].Value, &meta); err != nil {
			return nil, err
		}
		version = meta.Version
	}

	return keyRangeFromInternal(kRange, isLocked, version), nil
}

// TODO : unit tests
func (q *EtcdQDB) LockKeyRange(ctx context.Context, idKeyRange string) (*KeyRange, error) {
	spqrlog.Zero.Debug().
		Str("id", idKeyRange).
		Msg("etcdqdb: lock key range")
	return q.internalNoWaitLockKeyRange(ctx, idKeyRange)

}

// TODO : unit tests
func (q *EtcdQDB) UnlockKeyRange(ctx context.Context, keyRangeID string) error {
	spqrlog.Zero.Debug().
		Str("id", keyRangeID).
		Msg("etcdqdb: unlock key range")

	t := time.Now()
	_, err := q.cli.Delete(ctx, LockPath(keyRangeNodePath(keyRangeID)))
	if err != nil {
		return retry.RetryableError(err)
	}
	statistics.RecordQDBOperation("UnlockKeyRange", time.Since(t))
	statistics.LockStats.RecordUnlockKeyRange(keyRangeID, time.Now())
	return err
}

func (q *EtcdQDB) LockKeyRangeOps(ctx context.Context, id string) (*KeyRange, error) {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: acquire key range operation lock")

	lease, err := q.cli.Grant(ctx, KeyRangeOpLockLeaseTTL)
	if err != nil {
		return nil, err
	}

	keepAliveCh, err := q.cli.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease keep alive failed")
		return nil, err
	}

	resp, err := q.cli.
		Txn(ctx).If(
		clientv3util.KeyMissing(keyRangeOpLockNodePath(id)),
		clientv3util.KeyExists(keyRangeNodePath(id))).
		Then(
			clientv3.OpPut(keyRangeOpLockNodePath(id), "lock", clientv3.WithLease(lease.ID)),
			clientv3.OpGet(keyRangeNodePath(id)),
			clientv3.OpGet(LockPath(keyRangeNodePath(id))),
			clientv3.OpGet(keyRangeMetaNodePath(id))).
		Else(
			clientv3.OpGet(keyRangeNodePath(id)),
			clientv3.OpGet(keyRangeOpLockNodePath(id)),
		).
		Commit()
	if err != nil {
		return nil, err
	}

	if !resp.Succeeded {
		_, err := q.cli.Revoke(ctx, lease.ID)
		if err != nil {
			return nil, err
		}

		if len(resp.Responses) != 2 {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "unexpected number of responses while acquiring key range operation lock: expected 2, got %d", len(resp.Responses))
		}
		if resp.Responses[1].GetResponseRange().Count == 1 {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to acquire key range operation lock for key range \"%s\": lock is already taken", id)
		}
		if resp.Responses[0].GetResponseRange().Count == 0 {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to acquire key range operation lock for key range \"%s\": key range does not exist", id)
		}
	}

	if len(resp.Responses) != 4 {
		return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "unexpected number of responses while acquiring key range operation lock: expected 4, got %d", len(resp.Responses))
	}

	if resp.Responses[1].GetResponseRange().Count != 1 {
		return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "cannot get key range \"%s\" while acquiring operation lock: unexpected key count %d", id, resp.Responses[1].GetResponseRange().Count)
	}

	keyRange, err := q.parseKeyRange(resp.Responses[1], resp.Responses[2], resp.Responses[3])
	if err != nil {
		return nil, err
	}

	// okay, we acquired lock, time to spawn keep alive channel
	go func() {
		for resp := range keepAliveCh {
			spqrlog.Zero.Debug().
				Uint64("raft-term", resp.RaftTerm).
				Int64("lease-id", int64(resp.ID)).
				Msg("etcd keep alive channel")
		}
	}()

	return keyRange, nil
}

func (q *EtcdQDB) UnlockKeyRangeOps(ctx context.Context, id string) error {
	spqrlog.Zero.Debug().Str("key range id", id).Msg("etcdqdb: release key range operation lock")

	resp, err := q.cli.Txn(ctx).Then(clientv3.OpDelete(keyRangeOpLockNodePath(id))).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "failed to release operation lock for key range \"%s\": transaction failed", id)
	}
	return nil
}

func (q *EtcdQDB) ListLockedKeyRanges(ctx context.Context) ([]string, error) {
	spqrlog.Zero.Debug().
		Str("key-range lock request", "").
		Msg("etcdqdb: list locked key ranges")
	krLockNs := path.Join(lockNamespace, keyRangesNamespace)
	resp, err := q.cli.Get(ctx, krLockNs, clientv3.WithPrefix())
	result := make([]string, 0, len(resp.Kvs))
	if err != nil {
		return nil, err
	}
	for _, v := range resp.Kvs {
		etcdKey := string(v.Key)
		if strings.Index(etcdKey, krLockNs+"/") != 0 {
			return nil, spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "invalid key in etcd lock namespace:%s", etcdKey)
		}
		result = append(result, etcdKey[len(krLockNs)+1:])
	}
	return result, nil
}

// TODO : unit tests
func (q *EtcdQDB) CheckLockedKeyRange(ctx context.Context, id string) (*KeyRange, error) {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: check locked key range")

	t := time.Now()

	kRange, err := q.GetKeyRange(ctx, id)
	if err != nil {
		return nil, err
	}
	if !kRange.Locked {
		statistics.RecordQDBOperation("CheckLockedKeyRange", time.Since(t))
		return nil, spqrerror.Newf(spqrerror.SPQR_KEYRANGE_ERROR, "key range %v not locked", id)
	}
	statistics.RecordQDBOperation("CheckLockedKeyRange", time.Since(t))
	return kRange, nil
}

// TODO : unit tests
func (q *EtcdQDB) ShareKeyRange(id string) error {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: share key range")
	return fmt.Errorf("implement ShareKeyRange")
}

// TODO: unit tests
func (q *EtcdQDB) RenameKeyRange(ctx context.Context, krId, krIdNew string) error {
	spqrlog.Zero.Debug().
		Str("id", krId).
		Str("new id", krIdNew).
		Msg("etcdqdb: rename key range")

	t := time.Now()

	kr, err := q.fetchKeyRange(ctx, krId)
	if err != nil {
		return err
	}
	kr.KeyRangeID = krIdNew
	kr.Locked = false

	createStatements, err := q.CreateKeyRange(ctx, kr)
	if err != nil {
		return err
	}
	etcdCommands, conditions, err := packEtcdCommands(createStatements)
	if err != nil {
		return err
	}
	conditions = append(conditions, clientv3util.KeyMissing(keyRangeNodePath(krIdNew)))
	etcdCommands = append(etcdCommands,
		clientv3.OpDelete(keyRangeNodePath(krId)),
		clientv3.OpDelete(LockPath(keyRangeNodePath(krId))),
		clientv3.OpDelete(keyRangeMetaNodePath(krId)),
	)

	if err := execute(createStatements, q.cli.Txn(ctx), conditions, etcdCommands); err != nil {
		return err
	}
	statistics.RecordQDBOperation("RenameKeyRange", time.Since(t))
	return err
}

func execute(statements []QdbStatement, tx clientv3.Txn, conditions []clientv3.Cmp, etcdCommands []clientv3.Op) error {
	elseChecks := make([]clientv3.Op, 0, len(conditions))
	for _, cond := range conditions {
		elseChecks = append(elseChecks, clientv3.OpTxn([]clientv3.Cmp{cond}, nil, nil))
	}

	resp, err := tx.If(conditions...).Then(etcdCommands...).Else(elseChecks...).Commit()
	if err != nil {
		return err
	}
	if resp.Succeeded {
		return nil
	}

	for i, r := range resp.Responses {
		check := r.GetResponseTxn()
		if check == nil {
			return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid response for condition %d", i)
		}
		if check.Succeeded {
			continue
		}
		for _, stmt := range statements {
			if i < len(stmt.Conditions) {
				return stmt.Conditions[i].failureError()
			}
			i -= len(stmt.Conditions)
		}
		break
	}
	return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "could not commit transaction: comparison failed")
}

// ==============================================================================
//                           Transfer transactions
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) RecordTransferTx(ctx context.Context, key string, info *DataTransferTransaction) error {
	spqrlog.Zero.Debug().
		Str("key", key).
		Msg("etcdqdb: record data transfer tx")

	t := time.Now()
	bts, err := json.Marshal(info)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to marshal transaction")
		return err
	}

	_, err = q.cli.Put(ctx, transferTxNodePath(key), string(bts))
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to write transaction")
		return err
	}

	statistics.RecordQDBOperation("RecordTransferTx", time.Since(t))
	return nil
}

// TODO : unit tests
func (q *EtcdQDB) GetTransferTx(ctx context.Context, key string) (*DataTransferTransaction, error) {
	spqrlog.Zero.Debug().
		Str("key", key).
		Msg("etcdqdb: get data transfer tx")

	t := time.Now()
	resp, err := q.cli.Get(ctx, transferTxNodePath(key))
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to get transaction")
		return nil, err
	}

	var st DataTransferTransaction
	if len(resp.Kvs) == 0 {
		return nil, nil
	}

	if err := json.Unmarshal(resp.Kvs[0].Value, &st); err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to unmarshal transaction")
		return nil, err
	}
	statistics.RecordQDBOperation("GetTransferTx", time.Since(t))
	return &st, nil
}

// TODO : unit tests
func (q *EtcdQDB) RemoveTransferTx(ctx context.Context, key string) error {
	spqrlog.Zero.Debug().
		Str("key", key).
		Msg("etcdqdb: remove data transfer tx")

	t := time.Now()
	_, err := q.cli.Delete(ctx, transferTxNodePath(key))
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("failed to delete transaction")
		return err
	}
	statistics.RecordQDBOperation("RemoveTransferTx", time.Since(t))
	return nil
}

// ==============================================================================
//	                           COORDINATOR LOCK
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) TryCoordinatorLock(ctx context.Context, addr string) error {
	spqrlog.Zero.Debug().
		Str("address", addr).
		Msg("etcdqdb: try coordinator lock")

	leaseGrantResp, err := q.cli.Grant(ctx, CoordKeepAliveTTL)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease grant failed")
		return err
	}

	// KeepAlive attempts to keep the given lease alive forever. If the keepalive responses posted
	// to the channel are not consumed promptly the channel may become full. When full, the lease
	// client will continue sending keep alive requests to the etcd server, but will drop responses
	// until there is capacity on the channel to send more responses.

	keepAliveCh, err := q.cli.KeepAlive(context.Background(), leaseGrantResp.ID)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease keep alive failed")
		return err
	}

	op := clientv3.OpPut(coordLockKey, addr, clientv3.WithLease(clientv3.LeaseID(leaseGrantResp.ID)))
	tx := q.cli.Txn(ctx).If(clientv3util.KeyMissing(coordLockKey)).Then(op)
	stat, err := tx.Commit()
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: failed to commit coordinator lock")
		return err
	}

	if !stat.Succeeded {
		_, err := q.cli.Revoke(ctx, leaseGrantResp.ID)
		if err != nil {
			return err
		}
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "qdb is already in use")
	}

	// okay, we acquired lock, time to spawn keep alive channel
	go func() {
		for resp := range keepAliveCh {
			spqrlog.Zero.Debug().
				Uint64("raft-term", resp.RaftTerm).
				Int64("lease-id", int64(resp.ID)).
				Msg("etcd keep alive channel")
		}
	}()

	return nil
}

// TODO : unit tests
// TODO : implement
func (q *EtcdQDB) UpdateCoordinator(_ context.Context, _ string) error {
	return spqrerror.New(spqrerror.SPQR_NOT_IMPLEMENTED, "UpdateCoordinator not implemented")
}

// TODO : unit tests
func (q *EtcdQDB) GetCoordinator(ctx context.Context) (string, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: get coordinator addr")

	resp, err := q.cli.Get(ctx, coordLockKey)
	if err != nil {
		return "", err
	}

	switch len(resp.Kvs) {
	case 0:
		return "", spqrerror.New(spqrerror.SPQR_CONNECTION_ERROR, "coordinator address was not found")
	case 1:
		return string(resp.Kvs[0].Value), nil
	default:
		return "", spqrerror.New(spqrerror.SPQR_CONNECTION_ERROR, "multiple addresses were found")
	}
}

// ==============================================================================
//                                  ROUTERS
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) AddRouter(ctx context.Context, r *Router) error {
	spqrlog.Zero.Trace().
		Str("id", r.ID).
		Str("address", r.Address).
		Str("state", string(r.State)).
		Msg("etcdqdb: add router")

	bts, err := json.Marshal(r)
	if err != nil {
		return err
	}
	key := routerNodePath(r.ID)
	for {
		routers, err := q.cli.Get(ctx, routersNamespace, clientv3.WithPrefix())
		if err != nil {
			return err
		}
		for _, kv := range routers.Kvs {
			var router Router
			if err := json.Unmarshal(kv.Value, &router); err != nil {
				return err
			}
			if string(kv.Key) == key {
				return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "router id %s already exists", r.ID)
			}
			if router.Address == r.Address {
				return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "router with address %s already exists", r.Address)
			}
		}
		// A concurrent registration under another ID can claim the same address.
		resp, err := q.cli.Txn(ctx).If(
			clientv3util.KeyMissing(key),
			clientv3.Compare(clientv3.ModRevision(routersNamespace), "<", routers.Header.Revision+1).WithPrefix(),
		).Then(clientv3.OpPut(key, string(bts))).Commit()
		if err != nil || resp.Succeeded {
			return err
		}
	}
}

// TODO : unit tests
func (q *EtcdQDB) DeleteRouter(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: drop router")

	if id == "*" {
		id = ""
	}
	resp, err := q.cli.Delete(ctx, routerNodePath(id))
	if err != nil {
		return err
	}

	spqrlog.Zero.Debug().
		Interface("response", resp).
		Msg("etcdqdb: drop router")

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) DeleteRouterAll(ctx context.Context) error {

	resp, err := q.cli.Delete(ctx, routerNodePath(""), clientv3.WithPrefix())
	if err != nil {
		return err
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: unregister all routers")

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) OpenRouter(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: open router")
	getResp, err := q.cli.Get(ctx, routerNodePath(id))
	if err != nil {
		return err
	}
	if len(getResp.Kvs) == 0 {
		return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "router with id %s does not exist", id)
	}

	var routers []*Router
	for _, e := range getResp.Kvs {
		var st Router
		if err := json.Unmarshal(e.Value, &st); err != nil {
			return err
		}
		// TODO: create routers in qdb properly
		routers = append(routers, &st)
	}

	/*  */

	if len(routers) != 1 {
		return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "sync failed: more than one router with id %s", id)
	}

	if routers[0].State == OPENED {
		return nil
	}

	routers[0].State = OPENED

	bts, err := json.Marshal(routers[0])
	if err != nil {
		return err
	}
	resp, err := q.cli.Put(ctx, routerNodePath(routers[0].ID), string(bts))
	if err != nil {
		return err
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: put router to qdb")

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) CloseRouter(ctx context.Context, id string) error {
	spqrlog.Zero.Debug().
		Str("id", id).
		Msg("etcdqdb: close router")
	getResp, err := q.cli.Get(ctx, routerNodePath(id))
	if err != nil {
		return err
	}
	if len(getResp.Kvs) == 0 {
		return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "router with id %s does not exist", id)
	}

	var routers []*Router
	for _, e := range getResp.Kvs {
		var st Router
		if err := json.Unmarshal(e.Value, &st); err != nil {
			return err
		}
		// TODO: create routers in qdb properly
		routers = append(routers, &st)
	}

	if len(routers) != 1 {
		return spqrerror.Newf(spqrerror.SPQR_ROUTER_ERROR, "sync failed: more than one router with id %s", id)
	}

	if routers[0].State == CLOSED {
		return nil
	}

	routers[0].State = CLOSED

	bts, err := json.Marshal(routers[0])
	if err != nil {
		return err
	}
	resp, err := q.cli.Put(ctx, routerNodePath(routers[0].ID), string(bts))
	if err != nil {
		return err
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: put router to qdb")

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) ListRouters(ctx context.Context) ([]*Router, error) {

	t := time.Now()
	resp, err := q.cli.Get(ctx, routersNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	var ret []*Router
	for _, e := range resp.Kvs {
		var st Router
		if err := json.Unmarshal(e.Value, &st); err != nil {
			return nil, err
		}
		// TODO: create routers in qdb properly
		if len(st.State) == 0 {
			st.State = CLOSED
		}
		ret = append(ret, &st)
	}

	sort.Slice(ret, func(i, j int) bool {
		return ret[i].ID < ret[j].ID
	})

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: list routers")

	statistics.RecordQDBOperation("ListRouters", time.Since(t))
	return ret, nil
}

// ==============================================================================
//                                  SHARDS
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) AddShard(ctx context.Context, shard *Shard) error {

	t := time.Now()

	bytes, err := json.Marshal(shard)
	if err != nil {
		return err
	}
	resp, err := q.cli.Txn(ctx).
		If(
			//check exists shard with key
			clientv3.Compare(clientv3.Version(shardNodePath(shard.ID)), "=", 0),
		).
		Then(
			clientv3.OpPut(shardNodePath(shard.ID), string(bytes)),
		).
		Commit()

	if err != nil {
		return err
	}
	if len(resp.Responses) == 0 {
		return fmt.Errorf("shard with id %s already exists", shard.ID)
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: add shard")

	statistics.RecordQDBOperation("AddShard", time.Since(t))
	return nil
}

// TODO : unit tests
func (q *EtcdQDB) ListShards(ctx context.Context) ([]*Shard, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: list shards")
	t := time.Now()

	resp, err := q.cli.Get(ctx, shardsNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	shards := make([]*Shard, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var shard *Shard
		if err := json.Unmarshal(kv.Value, &shard); err != nil {
			return nil, err
		}
		shards = append(shards, shard)
	}

	sort.Slice(shards, func(i, j int) bool {
		return shards[i].ID < shards[j].ID
	})

	statistics.RecordQDBOperation("ListShards", time.Since(t))
	return shards, nil
}

func (q *EtcdQDB) GetShard(ctx context.Context, id string) (*Shard, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: get shard")
	t := time.Now()

	nodePath := shardNodePath(id)
	resp, err := q.cli.Get(ctx, nodePath)
	if err != nil {
		return nil, err
	}

	if len(resp.Kvs) == 0 {
		return nil, spqrerror.ShardNotFound(id)
	}
	if len(resp.Kvs) > 1 {
		return nil, spqrerror.Newf(spqrerror.SPQR_METADATA_CORRUPTION,
			"multiple metadata entries (%d) found for shard %q; expected exactly one",
			len(resp.Kvs), id)
	}

	shardInfo := &Shard{
		ID: id,
	}
	if err := json.Unmarshal(resp.Kvs[0].Value, shardInfo); err != nil {
		return nil, err
	}
	statistics.RecordQDBOperation("GetShard", time.Since(t))
	return shardInfo, nil
}

func (q *EtcdQDB) AlterShard(ctx context.Context, newShard *Shard) error {
	spqrlog.Zero.Trace().
		Str("id", newShard.ID).
		Msg("etcdqdb: alter shard options")

	return q.alterShard(ctx, newShard)
}

func (q *EtcdQDB) alterShard(ctx context.Context, shard *Shard) error {
	bytes, err := json.Marshal(shard)
	if err != nil {
		return err
	}
	resp, err := q.cli.Txn(ctx).
		If(
			//check exists shard with key
			clientv3.Compare(clientv3.Version(shardNodePath(shard.ID)), "!=", 0),
		).
		Then(
			clientv3.OpPut(shardNodePath(shard.ID), string(bytes)),
		).
		Commit()

	if err != nil {
		return err
	}
	if len(resp.Responses) == 0 {
		return fmt.Errorf("shard with id %s does not exist", shard.ID)
	}

	return nil
}

// TODO : unit tests
func (q *EtcdQDB) DropShard(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: drop shard")
	t := time.Now()

	nodePath := shardNodePath(id)
	_, err := q.cli.Delete(ctx, nodePath)
	statistics.RecordQDBOperation("DropShard", time.Since(t))
	return err
}

// ==============================================================================
//                               REFERENCE RELATIONS
// ==============================================================================

// CreateReferenceRelation implements XQDB.
func (q *EtcdQDB) CreateReferenceRelation(ctx context.Context, r *ReferenceRelation) error {
	spqrlog.Zero.Trace().
		Str("tablename", r.TableName).
		Msg("etcdqdb: create reference relation")

	rrJson, err := json.Marshal(r)
	if err != nil {
		return err
	}
	key := referenceRelationNodePath(&rfqn.RelationFQN{
		RelationName: r.TableName,
		SchemaName:   r.SchemaName,
	})
	resp, err := q.cli.Txn(ctx).If(clientv3util.KeyMissing(key)).Then(clientv3.OpPut(key, string(rrJson))).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return fmt.Errorf("reference relation %s already exists", r.TableName)
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: create reference relation response")

	return nil
}

// GetReferenceRelation implements XQDB.
func (q *EtcdQDB) GetReferenceRelation(ctx context.Context, relation *rfqn.RelationFQN) (*ReferenceRelation, error) {
	spqrlog.Zero.Trace().
		Str("tablename", relation.String()).
		Msg("etcdqdb: get reference relation")

	nodePath := referenceRelationNodePath(relation)
	resp, err := q.cli.Get(ctx, nodePath)
	if err != nil {
		return nil, err
	}

	matched := exactMatchedKVs(resp, nodePath)
	if len(matched) == 0 {
		return nil, spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "reference relation \"%s\" not found", relation)
	}
	if len(matched) > 1 {
		return nil, spqrerror.NewByCode(spqrerror.SPQR_METADATA_CORRUPTION)
	}

	var refRel *ReferenceRelation
	if err := json.Unmarshal(matched[0].Value, &refRel); err != nil {
		return nil, err
	}

	return refRel, nil
}

// AlterReferenceRelationStorage implements XQDB.
func (q *EtcdQDB) AlterReferenceRelationStorage(ctx context.Context, relation *rfqn.RelationFQN, shs []string) error {
	spqrlog.Zero.Trace().
		Str("tablename", relation.String()).
		Strs("shards", shs).
		Msg("etcdqdb: alter reference relation shards")

	nodePath := referenceRelationNodePath(relation)

	resp, err := q.cli.Get(ctx, nodePath)
	if err != nil {
		return err
	}
	matched := exactMatchedKVs(resp, nodePath)

	switch len(matched) {
	case 0:
		return spqrerror.Newf(
			spqrerror.SPQR_OBJECT_NOT_EXIST,
			"reference relation \"%s\" not found", relation)
	case 1:

		var rrs *ReferenceRelation
		if err := json.Unmarshal(matched[0].Value, &rrs); err != nil {
			return err
		}
		rrs.ShardIDs = shs

		rrJson, err := json.Marshal(rrs)
		if err != nil {
			return err
		}

		resp, err := q.cli.Put(ctx, nodePath, string(rrJson))

		spqrlog.Zero.Trace().
			Interface("response", resp).
			Msg("etcdqdb: AlterReferenceRelationStorage done")

		return err
	default:
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "too much reference relations matched: %d", len(matched))
	}
}

// DropReferenceRelation implements XQDB.
func (q *EtcdQDB) DropReferenceRelation(ctx context.Context, relation *rfqn.RelationFQN) error {
	spqrlog.Zero.Trace().
		Str("tablename", relation.String()).
		Msg("etcdqdb: drop reference relation")

	nodePath := referenceRelationNodePath(relation)

	resp, err := q.cli.Get(ctx, nodePath)
	if err != nil {
		return err
	}
	matched := exactMatchedKVs(resp, nodePath)

	switch len(matched) {
	case 0:
		return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "reference relation \"%s\" not found", relation)
	case 1:

		var rrs *ReferenceRelation
		if err := json.Unmarshal(matched[0].Value, &rrs); err != nil {
			return err
		}

		resp, err := q.cli.Delete(ctx, nodePath)

		spqrlog.Zero.Trace().
			Interface("response", resp).
			Msg("etcdqdb: drop reference relation")

		if err != nil {
			return err
		}
		/* Drop all related mappings */
		_, err = q.cli.Delete(ctx, relationMappingNodePath(relation))
		return err
	default:
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "too much reference relations matched: %d", len(matched))
	}
}

// ListReferenceRelations implements XQDB.
func (q *EtcdQDB) ListReferenceRelations(ctx context.Context) ([]*ReferenceRelation, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: list reference relations")

	resp, err := q.cli.Get(ctx, referenceRelationsNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	dds := make([]*ReferenceRelation, 0, len(resp.Kvs))

	for _, kv := range resp.Kvs {
		var refRelation *ReferenceRelation
		err := json.Unmarshal(kv.Value, &refRelation)
		if err != nil {
			return nil, err
		}

		dds = append(dds, refRelation)
	}

	sort.Slice(dds, func(i, j int) bool {
		return dds[i].TableName < dds[j].TableName
	})

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: list reference relations")
	return dds, nil
}

// ==============================================================================
//                                  DISTRIBUTIONS
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) CreateDistribution(ctx context.Context, distribution *Distribution) ([]QdbStatement, error) {
	statements, err := q.putDistribution(ctx, distribution)
	if err != nil {
		return nil, err
	}
	statements[0].onConflict = ErrDistributionExists
	return statements, nil
}

func (q *EtcdQDB) putDistribution(_ context.Context, distribution *Distribution) ([]QdbStatement, error) {
	spqrlog.Zero.Trace().
		Str("id", distribution.ID).
		Msg("etcdqdb: add distribution")

	distrJson, err := json.Marshal(distribution)
	if err != nil {
		return nil, err
	}
	resp := NewQdbStatement(CmdPut, distributionNodePath(distribution.ID), string(distrJson))
	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: add distribution")
	return []QdbStatement{resp}, nil
}

// TODO : unit tests
func (q *EtcdQDB) ListDistributions(ctx context.Context) ([]*Distribution, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: list distributions")

	resp, err := q.cli.Get(ctx, distributionNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	dds := make([]*Distribution, 0, len(resp.Kvs))

	for _, kv := range resp.Kvs {
		var distr *Distribution
		err := json.Unmarshal(kv.Value, &distr)
		if err != nil {
			return nil, err
		}

		dds = append(dds, distr)
	}

	sort.Slice(dds, func(i, j int) bool {
		return dds[i].ID < dds[j].ID
	})

	spqrlog.Zero.Trace().
		Interface("response", dds).
		Msg("etcdqdb: list distributions")
	return dds, nil
}

func (q *EtcdQDB) DropDistribution(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: drop distribution")

	resp, err := q.cli.Get(ctx, distributionNodePath(id))
	if err != nil {
		return err
	}
	matched := exactMatchedKVs(resp, distributionNodePath(id))

	switch len(matched) {
	case 0:
		return spqrerror.New(spqrerror.SPQR_OBJECT_NOT_EXIST, "no such distribution present in qdb")
	case 1:

		var distrib *Distribution
		if err := json.Unmarshal(matched[0].Value, &distrib); err != nil {
			return err
		}

		resp, err := q.cli.Delete(ctx, distributionNodePath(id))

		spqrlog.Zero.Trace().
			Interface("response", resp).
			Msg("etcdqdb: drop distribution")

		if err != nil {
			return err
		}

		for _, r := range distrib.Relations {
			_, err := q.cli.Delete(ctx, relationMappingNodePath(r.QualifiedName()))
			if err != nil {
				return err
			}
		}

		return nil
	default:
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "too much distributions matched: %d", len(matched))
	}
}

// TODO : unit tests
func (q *EtcdQDB) AlterDistributionAttach(ctx context.Context, id string, rels []*DistributedRelation) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: attach table to distribution")

	distribution, err := q.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	distribution.Version++

	if distribution.FQNRelations == nil {
		distribution.FQNRelations = map[string]*DistributedRelation{}
	}

	for _, rel := range rels {

		/* Now attach. For now, always attach to old path.
		 * In future, we will attach new relation to fqn_relations.
		 */

		qname := rel.QualifiedName()
		ds, err := q.GetRelationDistribution(ctx, qname)

		switch e := err.(type) {
		case *spqrerror.SpqrError:
			if e.ErrorCode != spqrerror.SPQR_OBJECT_NOT_EXIST {
				return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is already attached", qname.String())
			}

			distribution.Relations[rel.Name] = rel
		default:
			if err != nil {
				return err
			}
			if r, ok := ds.GetRelation(qname); ok {
				if r.SchemaName == rel.SchemaName {
					return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is already attached", qname.String())
				} else {
					/* Ok, store this to FQN relations. */

					distribution.FQNRelations[rel.QualifiedName().MetadataKey()] = rel
				}
			} else {
				return spqrerror.NewByCode(spqrerror.SPQR_METADATA_CORRUPTION)
			}
		}

		resp, err := q.cli.Put(ctx, relationMappingNodePath(rel.QualifiedName()), id)
		spqrlog.Zero.Trace().
			Interface("response", resp).
			Msg("etcdqdb: attach table to distribution")
		if err != nil {
			return err
		}
	}

	if operations, err := q.putDistribution(ctx, distribution); err != nil {
		return err
	} else {
		return q.ExecNoTransaction(ctx, operations)
	}
}

// TODO: unit tests
func (q *EtcdQDB) AlterDistributionDetach(ctx context.Context, id string, relation *rfqn.RelationFQN) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Str("relation", relation.String()).
		Msg("etcdqdb: detach table from distribution")

	distribution, err := q.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	distribution.Version++

	if err := q.AlterSequenceDetachRelation(ctx, relation); err != nil {
		return err
	}

	delete(distribution.Relations, relation.RelationName)
	var operations []QdbStatement
	if operations, err = q.putDistribution(ctx, distribution); err != nil {
		return err
	}
	if err = q.ExecNoTransaction(ctx, operations); err != nil {
		return err
	}
	_, err = q.cli.Delete(ctx, relationMappingNodePath(relation))
	return err
}

// TODO : unit tests
func (q *EtcdQDB) AlterDistributedRelation(ctx context.Context, id string, rel *DistributedRelation) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: alter distributed table")

	distribution, err := q.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	distribution.Version++

	if dsRel, ok := distribution.Relations[rel.Name]; !ok {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", rel.Name)
	} else {
		rel.Version = dsRel.Version + 1
	}
	distribution.Relations[rel.Name] = rel
	qname := rel.QualifiedName()
	if ds, err := q.GetRelationDistribution(ctx, qname); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", rel.Name)
	} else if ds.ID != id {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is attached to distribution \"%s\", attempt to alter in distribution \"%s\"", rel.Name, ds.ID, id)
	}

	if operations, err := q.putDistribution(ctx, distribution); err != nil {
		return err
	} else {
		return q.ExecNoTransaction(ctx, operations)
	}
}

// TODO : unit tests
func (q *EtcdQDB) AlterDistributedRelationSchema(ctx context.Context, id string, relationFQN *rfqn.RelationFQN, schemaName string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Str("relationFQN", relationFQN.String()).
		Str("schemaName", schemaName).
		Msg("etcdqdb: alter distributed relation schema")

	distribution, err := q.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	distribution.Version++
	dsRel, ok := distribution.Relations[relationFQN.RelationName]
	if !ok {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	}
	dsRel.SchemaName = schemaName
	dsRel.Version++
	if ds, err := q.GetRelationDistribution(ctx, relationFQN); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	} else if ds.ID != id {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is attached to distribution \"%s\", attempt to alter in distribution \"%s\"", relationFQN.String(), ds.ID, id)
	}

	if operations, err := q.putDistribution(ctx, distribution); err != nil {
		return err
	} else {
		return q.ExecNoTransaction(ctx, operations)
	}
}

// TODO : unit tests
func (q *EtcdQDB) AlterReplicatedRelationSchema(ctx context.Context, dsID string, relationFQN *rfqn.RelationFQN, schemaName string) error {
	spqrlog.Zero.Trace().
		Str("relationFQN", relationFQN.String()).
		Str("schemaName", schemaName).
		Msg("etcdqdb: alter replicated relation schema")

	distribution, err := q.GetDistribution(ctx, dsID)
	if err != nil {
		return err
	}
	distribution.Version++

	dsRel, ok := distribution.Relations[relationFQN.RelationName]
	if !ok {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	}
	dsRel.SchemaName = schemaName
	dsRel.Version++
	if ds, err := q.GetRelationDistribution(ctx, relationFQN); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	} else if ds.ID != dsID {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is attached to distribution \"%s\", attempt to alter in distribution \"%s\"", relationFQN, ds.ID, dsID)
	}
	rel, err := q.GetReferenceRelation(ctx, relationFQN)
	if err != nil {
		return fmt.Errorf("failed to get reference table: %s", err)
	}
	rel.SchemaName = schemaName
	rel.Version++
	relJson, err := json.Marshal(rel)
	if err != nil {
		return fmt.Errorf("failed to marshal reference table: %s", err)
	}

	distrJson, err := json.Marshal(distribution)
	if err != nil {
		return err
	}
	_, err = q.cli.Txn(ctx).Then(
		clientv3.OpPut(distributionNodePath(distribution.ID), string(distrJson)),
		clientv3.OpPut(referenceRelationNodePath(relationFQN), string(relJson)),
	).Commit()
	return err
}

// TODO : unit tests
func (q *EtcdQDB) AlterDistributedRelationDistributionKey(ctx context.Context, id string, relationFQN *rfqn.RelationFQN, distributionKey []DistributionKeyEntry) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Str("relationFQN", relationFQN.RelationName).
		Msg("etcdqdb: alter distributed relation distribution key")

	distribution, err := q.GetDistribution(ctx, id)
	if err != nil {
		return err
	}
	distribution.Version++

	rel, ok := distribution.Relations[relationFQN.RelationName]
	if !ok {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	}
	rel.DistributionKey = distributionKey
	rel.Version++
	if ds, err := q.GetRelationDistribution(ctx, relationFQN); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "relation \"%s\" is not attached", relationFQN.String())
	} else if ds.ID != id {
		return spqrerror.Newf(
			spqrerror.SPQR_INVALID_REQUEST,
			"relation \"%s\" is attached to distribution \"%s\", attempt to alter in distribution \"%s\"", relationFQN, ds.ID, id)
	}

	if operations, err := q.putDistribution(ctx, distribution); err != nil {
		return err
	} else {
		return q.ExecNoTransaction(ctx, operations)
	}
}

// TODO : unit tests
func (q *EtcdQDB) GetDistribution(ctx context.Context, id string) (*Distribution, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: get distribution by id")

	resp, err := q.cli.Get(ctx, distributionNodePath(id))
	if err != nil {
		return nil, err
	}
	matched := exactMatchedKVs(resp, distributionNodePath(id))

	if len(matched) == 0 {
		return nil, spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "distribution \"%s\" not found", id)
	}
	if len(matched) > 1 {
		return nil, spqrerror.NewByCode(spqrerror.SPQR_METADATA_CORRUPTION)
	}

	var distrib *Distribution
	if err := json.Unmarshal(matched[0].Value, &distrib); err != nil {
		return nil, err
	}

	return distrib, nil
}

// TODO : unit tests
func (q *EtcdQDB) CheckDistribution(ctx context.Context, id string) (bool, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: check for distribution")

	resp, err := q.cli.Get(ctx, distributionNodePath(id), clientv3.WithCountOnly())
	if err != nil {
		return false, err
	}

	return resp.Count == 1, nil
}

// TODO : unit tests
func (q *EtcdQDB) GetRelationDistribution(ctx context.Context, relationFQN *rfqn.RelationFQN) (*Distribution, error) {
	spqrlog.Zero.Trace().
		Str("relation", relationFQN.RelationName).
		Msg("etcdqdb: get distribution for relation")

	resp, err := q.cli.Get(ctx, relationMappingNodePath(relationFQN))
	if err != nil {
		return nil, err
	}
	switch len(resp.Kvs) {
	case 0:
		/* If /relation_mapping/relname is missing, we are not done yet.
		* Try lookup by full name.
		 */

		{
			respModern, err := q.cli.Get(ctx, relationMappingNodePathV2(relationFQN))
			if err != nil {
				return nil, err
			}

			/*  case 0 here is not much different from first one. */
			if len(respModern.Kvs) == 1 {
				id := string(respModern.Kvs[0].Value)
				return q.GetDistribution(ctx, id)
			}
		}

		return nil, spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "distribution for relation \"%s\" not found", relationFQN)
	case 1:
		id := string(resp.Kvs[0].Value)
		return q.GetDistribution(ctx, id)
	default:
		// metadata corruption
		return nil, spqrerror.NewByCode(spqrerror.SPQR_METADATA_CORRUPTION)
	}
}

// ==============================================================================
//                               UNIQUE INDEXES
// ==============================================================================

func (q *EtcdQDB) ListUniqueIndexes(ctx context.Context) (map[string]*UniqueIndex, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: list unique indexes")

	resp, err := q.cli.Get(ctx, uniqueIndexesNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	res := make(map[string]*UniqueIndex)
	for _, kv := range resp.Kvs {
		var idx *UniqueIndex
		if err := json.Unmarshal(kv.Value, &idx); err != nil {
			return nil, err
		}
		res[idx.ID] = idx
	}
	return res, nil
}

func (q *EtcdQDB) CreateUniqueIndex(ctx context.Context, idx *UniqueIndex) error {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: create unique index")

	tx, err := NewTransaction()
	if err != nil {
		return err
	}
	if err := q.BeginTransaction(ctx, tx); err != nil {
		return err
	}

	ds, err := q.GetDistribution(ctx, idx.DistributionId)
	if err != nil {
		return err
	}
	ds.UniqueIndexes[idx.ID] = idx
	idxJson, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	currRelIdxs, _, err := q.listRelationIndexesWithVersion(ctx, idx.Relation)
	if err != nil {
		return err
	}
	for _, col := range idx.ColumnNames {
		currRelIdxs[col] = idx
	}
	idxsByRelJson, err := json.Marshal(currRelIdxs)
	if err != nil {
		return err
	}
	dsCommand, err := q.putDistribution(ctx, ds)
	if err != nil {
		return err
	}
	if err = tx.Append(dsCommand); err != nil {
		return err
	}

	if err = tx.Append([]QdbStatement{
		NewQdbStatement(CmdPut, uniqueIndexNodePath(idx.ID), string(idxJson)).
			WithCondition(ConditionKeyAbsent, uniqueIndexNodePath(idx.ID), "", fmt.Sprintf("unique index \"%s\"", idx.ID)),
		NewQdbStatement(CmdPut, uniqueIndexesByRelationNodePath(idx.Relation), string(idxsByRelJson)),
	}); err != nil {
		return err
	}
	return q.CommitTransaction(ctx, tx)
}

func (q *EtcdQDB) DropUniqueIndex(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: drop unique index")

	tx, err := NewTransaction()
	if err != nil {
		return err
	}
	if err := q.BeginTransaction(ctx, tx); err != nil {
		return err
	}

	resp, err := q.cli.Get(ctx, uniqueIndexNodePath(id))
	if err != nil {
		return err
	}

	if len(resp.Kvs) == 0 {
		return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "unique index %q not found", id)
	}

	var idx *UniqueIndex
	if err = json.Unmarshal(resp.Kvs[0].Value, &idx); err != nil {
		return err
	}
	ds, err := q.GetDistribution(ctx, idx.DistributionId)
	if err != nil {
		return err
	}
	delete(ds.UniqueIndexes, id)

	currRelIdxs, _, err := q.listRelationIndexesWithVersion(ctx, idx.Relation)
	if err != nil {
		return err
	}
	for _, col := range idx.ColumnNames {
		delete(currRelIdxs, col)
	}
	idxsByRelJson, err := json.Marshal(currRelIdxs)
	if err != nil {
		return err
	}

	dsCommand, err := q.putDistribution(ctx, ds)
	if err != nil {
		return err
	}
	if err = tx.Append(dsCommand); err != nil {
		return err
	}

	if err := tx.Append([]QdbStatement{
		NewQdbStatement(CmdDelete, uniqueIndexNodePath(idx.ID), "").
			WithCondition(ConditionKeyPresent, uniqueIndexNodePath(idx.ID), "", fmt.Sprintf("unique index \"%s\"", idx.ID)),
		NewQdbStatement(CmdPut, uniqueIndexesByRelationNodePath(idx.Relation), string(idxsByRelJson)),
	}); err != nil {
		return err
	}
	return q.CommitTransaction(ctx, tx)
}

func (q *EtcdQDB) ListRelationIndexes(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*UniqueIndex, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: list relation unique indexes")

	idxs, _, err := q.listRelationIndexesWithVersion(ctx, relationFQN)
	return idxs, err
}

func (q *EtcdQDB) listRelationIndexesWithVersion(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]*UniqueIndex, int64, error) {
	resp, err := q.cli.Get(ctx, uniqueIndexesByRelationNodePath(relationFQN))
	if err != nil {
		return nil, 0, err
	}
	if resp.Count == 0 {
		return map[string]*UniqueIndex{}, 0, nil
	}

	idxs := make(map[string]*UniqueIndex)
	if err = json.Unmarshal(resp.Kvs[0].Value, &idxs); err != nil {
		return nil, 0, err
	}
	return idxs, resp.Kvs[0].Version, nil
}

// ==============================================================================
//                                    TASKS
// ==============================================================================

func (q *EtcdQDB) ListTaskGroups(ctx context.Context) (map[string]*MoveTaskGroup, error) {

	t := time.Now()
	res := make(map[string]*MoveTaskGroup)

	resp, err := q.cli.Get(ctx, taskGroupsNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	for _, kv := range resp.Kvs {
		id := string(kv.Key)[len(taskGroupsNamespace):]
		var task *MoveTaskGroup
		if err := json.Unmarshal(kv.Value, &task); err != nil {
			return nil, err
		}
		spqrlog.Zero.Trace().Str("id", id).Msg("list task group")
		res[id] = task
	}

	statistics.RecordQDBOperation("ListTaskGroups", time.Since(t))
	return res, nil
}

// TODO: unit tests
func (q *EtcdQDB) GetMoveTaskGroup(ctx context.Context, id string) (*MoveTaskGroup, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: get task group")

	t := time.Now()

	resp, err := q.cli.Get(ctx, taskGroupNodePath(id))
	if err != nil {
		return nil, fmt.Errorf("failed to get task group: %s", err)
	}

	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	var taskGroup *MoveTaskGroup
	if err := json.Unmarshal(resp.Kvs[0].Value, &taskGroup); err != nil {
		return nil, fmt.Errorf("failed to unmarshal task group: %s", err)
	}

	statistics.RecordQDBOperation("GetMoveTaskGroup", time.Since(t))
	return taskGroup, nil
}

// TODO: unit tests
func (q *EtcdQDB) WriteMoveTaskGroup(ctx context.Context, id string, group *MoveTaskGroup, totalKeys int64, task *MoveTask) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: write task group")

	t := time.Now()

	group.CreatedAt = t

	groupJson, err := json.Marshal(group)
	if err != nil {
		return err
	}
	cmp := []clientv3.Cmp{
		clientv3.Compare(clientv3.Version(taskGroupNodePath(id)), "=", 0),
	}

	ops := []clientv3.Op{
		clientv3.OpPut(taskGroupNodePath(id), string(groupJson)),
		clientv3.OpPut(totalKeysNodePath(id), fmt.Sprintf("%d", totalKeys)),
		clientv3.OpDelete(taskGroupStopFlagNodePath(id)),
	}
	if group.Issuer != nil && group.Issuer.Type == IssuerRedistributeTask {
		ops = append(ops, clientv3.OpPut(redistributeTaskTaskGroupIdNodePath(group.Issuer.Id), id))
	}
	if task != nil {
		taskJson, err := json.Marshal(task)
		if err != nil {
			return err
		}

		ops = append(ops,
			clientv3.OpPut(moveTaskNodePath(task.ID), string(taskJson)),
			clientv3.OpPut(moveTaskByGroupNodePath(id), task.ID),
		)
		cmp = append(cmp, clientv3.Compare(clientv3.Version(moveTaskNodePath(task.ID)), "=", 0))
	}
	txResp, err := q.cli.Txn(ctx).If(cmp...).Then(ops...).Commit()
	if err != nil {
		return fmt.Errorf("failed to write move task group metadata: %s", err)
	}
	if !txResp.Succeeded {
		return fmt.Errorf("failed to write move task group: tx precondition failed")
	}
	statistics.RecordQDBOperation("WriteMoveTaskGroup", time.Since(t))
	return nil
}

// TODO: unit tests
func (q *EtcdQDB) GetMoveTaskGroupTotalKeys(ctx context.Context, id string) (int64, error) {
	resp, err := q.cli.Get(ctx, totalKeysNodePath(id))
	if err != nil {
		return -1, err
	}
	if resp.Count == 0 {
		return 0, nil
	}
	res, err := strconv.ParseInt(string(resp.Kvs[0].Value), 10, 64)
	if err != nil {
		spqrlog.Zero.Trace().
			Str("id", id).Err(err).Msg("etcdqdb: failed to get total key count")

		return -1, spqrerror.Newf(spqrerror.SPQR_METADATA_CORRUPTION, "failed to convert current task index to integer: %s", resp.Kvs[0].Value)
	}

	spqrlog.Zero.Trace().
		Str("id", id).Int64("keys", res).Msg("etcdqdb: total key count")

	return res, nil
}

// TODO: unit tests
func (q *EtcdQDB) UpdateMoveTaskGroupTotalKeys(ctx context.Context, id string, totalKeys int64) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Int64("count", totalKeys).
		Msg("etcdqdb: update move task group total key count")
	_, err := q.cli.Put(ctx, totalKeysNodePath(id), strconv.FormatInt(totalKeys, 10))
	return err
}

// TODO: unit tests
// TODO: drop move task
func (q *EtcdQDB) DropMoveTaskGroup(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: remove task group")
	t := time.Now()

	if _, err := q.cli.Txn(ctx).Then(
		clientv3.OpDelete(taskGroupNodePath(id)),
		clientv3.OpDelete(totalKeysNodePath(id)),
		clientv3.OpDelete(taskGroupStopFlagNodePath(id)),
		clientv3.OpDelete(taskGroupStatusNodePath(id)),
		clientv3.OpDelete(taskGroupLockNodePath(id)),
	).Commit(); err != nil {
		return fmt.Errorf("failed to delete move task group metadata: %s", err)
	}

	statistics.RecordQDBOperation("DropMoveTaskGroup", time.Since(t))
	return nil
}

func (q *EtcdQDB) GetMoveTaskByGroup(ctx context.Context, taskGroupID string) (*MoveTask, error) {
	spqrlog.Zero.Trace().
		Str("id", taskGroupID).
		Msg("etcdqdb: get move task by group")
	t := time.Now()

	path := moveTaskByGroupNodePath(taskGroupID)
	resp, err := q.cli.Get(ctx, path)
	if err != nil {
		return nil, err
	}
	switch len(resp.Kvs) {
	case 0:
		statistics.RecordQDBOperation("GetMoveTaskIDByGroup", time.Since(t))
		return nil, nil
	case 1:
		statistics.RecordQDBOperation("GetMoveTaskIDByGroup", time.Since(t))
		return q.GetMoveTask(ctx, string(resp.Kvs[0].Value))
	default:
		statistics.RecordQDBOperation("GetMoveTaskIDByGroup", time.Since(t))
		return nil, fmt.Errorf("too many values by \"%s\" key", path)
	}
}

// TODO unit test
func (q *EtcdQDB) AddMoveTaskGroupStopFlag(ctx context.Context, id string, immediate bool) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: put task group stop flag")
	t := time.Now()

	kind := StopTaskGroup

	if immediate {
		kind = StopTaskGroupImmediate
	}

	_, err := q.cli.Put(ctx, taskGroupStopFlagNodePath(id), kind)
	if err != nil {
		return err
	}
	statistics.RecordQDBOperation("AddMoveTaskGroupStopFlag", time.Since(t))
	return nil
}

// TODO unit test
func (q *EtcdQDB) CheckMoveTaskGroupStopFlag(ctx context.Context, id string) (bool, bool, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: check for task group stop flag")
	t := time.Now()

	resp, err := q.cli.Get(ctx, taskGroupStopFlagNodePath(id))
	if err != nil {
		return false, false, err
	}
	kind := StopTaskGroup
	if resp.Count > 0 {
		kind = string(resp.Kvs[0].Value)
	}
	statistics.RecordQDBOperation("CheckMoveTaskGroupStopFlag", time.Since(t))
	return resp.Count > 0, kind == StopTaskGroupImmediate, nil
}

// TODO unit test
func (q *EtcdQDB) WriteMoveTask(ctx context.Context, task *MoveTask) error {
	spqrlog.Zero.Trace().Str("id", task.ID).Msg("etcdqdb: write move task")

	taskJson, err := json.Marshal(task)
	if err != nil {
		return err
	}
	taskGroupID := task.TaskGroupID
	resp, err := q.cli.Txn(ctx).
		If(
			clientv3.Compare(clientv3.Version(moveTaskNodePath(task.ID)), "=", 0),
			clientv3.Compare(clientv3.Version(taskGroupNodePath(taskGroupID)), "!=", 0),
		).
		Then(
			clientv3.OpPut(moveTaskNodePath(task.ID), string(taskJson)),
			clientv3.OpPut(moveTaskByGroupNodePath(taskGroupID), task.ID),
		).
		Else(
			clientv3.OpGet(moveTaskNodePath(task.ID), clientv3.WithCountOnly()),
			clientv3.OpGet(taskGroupNodePath(taskGroupID), clientv3.WithCountOnly()),
		).
		Commit()

	if err != nil {
		return fmt.Errorf("failed to write move task: %s", err)
	}
	if !resp.Succeeded {
		if len(resp.Responses) != 2 {
			return fmt.Errorf("unexpected response count: write move task \"%s\" response parts count=%d", task.ID, len(resp.Responses))
		}
		if resp.Responses[0].GetResponseRange().Count > 0 {
			return fmt.Errorf("failed to write move task \"%s\": move task already exists", task.ID)
		}
		if resp.Responses[1].GetResponseRange().Count == 0 {
			return fmt.Errorf("failed to write move task \"%s\": task group \"%s\" does not exist", task.ID, taskGroupID)
		}
		return fmt.Errorf("failed to write move task \"%s\": tx precondition failed, reason unknown", task.ID)
	}
	return nil
}

// TODO unit test
func (q *EtcdQDB) UpdateMoveTask(ctx context.Context, task *MoveTask) error {
	spqrlog.Zero.Trace().Str("id", task.ID).Msg("etcdqdb: update move task")

	taskJson, err := json.Marshal(task)
	if err != nil {
		return err
	}
	resp, err := q.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(moveTaskNodePath(task.ID)), "!=", 0)).
		Then(clientv3.OpPut(moveTaskNodePath(task.ID), string(taskJson))).
		Commit()

	if err != nil {
		return fmt.Errorf("failed to update move task: %s", err)
	}
	if !resp.Succeeded {
		return fmt.Errorf("failed to update move task: IDs differ")
	}
	return nil
}

// TODO unit test
func (q *EtcdQDB) ListMoveTasks(ctx context.Context) (map[string]*MoveTask, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: list move tasks")

	resp, err := q.cli.Get(ctx, moveTaskNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	res := make(map[string]*MoveTask)
	for _, kv := range resp.Kvs {
		var task *MoveTask
		if err := json.Unmarshal(kv.Value, &task); err != nil {
			return nil, err
		}
		res[task.ID] = task
	}

	return res, nil
}

// TODO unit test
func (q *EtcdQDB) GetMoveTask(ctx context.Context, id string) (*MoveTask, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: get move task")

	resp, err := q.cli.Get(ctx, moveTaskNodePath(id))
	if err != nil {
		return nil, err
	}
	var task *MoveTask
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(resp.Kvs[0].Value, &task); err != nil {
		return nil, err
	}

	return task, nil
}

// TODO unit test
func (q *EtcdQDB) DropMoveTask(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().Msg("etcdqdb: remove move task")

	task, err := q.GetMoveTask(ctx, id)
	if err != nil {
		return err
	}

	_, err = q.cli.Txn(ctx).Then(
		clientv3.OpDelete(moveTaskNodePath(id)),
		clientv3.OpDelete(moveTaskByGroupNodePath(task.TaskGroupID)),
	).Commit()
	return err
}

func (q *EtcdQDB) ListRedistributeTasks(ctx context.Context) ([]*RedistributeTask, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: list redistribute tasks")

	resp, err := q.cli.Get(ctx, redistributeTasksNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	res := make([]*RedistributeTask, len(resp.Kvs))

	for i, kv := range resp.Kvs {
		var task *RedistributeTask
		if err := json.Unmarshal(kv.Value, &task); err != nil {
			return nil, err
		}
		res[i] = task
	}

	return res, nil
}

// TODO: unit tests
func (q *EtcdQDB) GetRedistributeTask(ctx context.Context, id string) (*RedistributeTask, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: get redistribute task")

	resp, err := q.cli.Get(ctx, redistributeTaskNodePath(id))
	if err != nil {
		return nil, err
	}

	if len(resp.Kvs) == 0 {
		return nil, nil
	}

	var task *RedistributeTask
	if err := json.Unmarshal(resp.Kvs[0].Value, &task); err != nil {
		return nil, err
	}

	return task, nil
}

// TODO: unit tests
func (q *EtcdQDB) CreateRedistributeTask(ctx context.Context, task *RedistributeTask) error {
	spqrlog.Zero.Trace().
		Str("id", task.ID).
		Msg("etcdqdb: create redistribute task")

	taskJson, err := json.Marshal(task)
	if err != nil {
		return err
	}

	resp, err := q.cli.Txn(ctx).
		If(
			clientv3util.KeyMissing(redistributeTaskNodePath(task.ID)),
			clientv3util.KeyMissing(keyRangeRedistributeTaskNodePath(task.KeyRangeId)),
		).
		Then(
			clientv3.OpPut(redistributeTaskNodePath(task.ID), string(taskJson)),
			clientv3.OpPut(keyRangeRedistributeTaskNodePath(task.KeyRangeId), task.ID),
		).
		Else(
			clientv3.OpGet(keyRangeRedistributeTaskNodePath(task.KeyRangeId)),
			clientv3.OpGet(redistributeTaskNodePath(task.ID)),
		).
		Commit()
	if err != nil {
		return fmt.Errorf("could not create redistribute task: error executing transaction: %s", err)
	}
	if !resp.Succeeded {
		if len(resp.Responses) != 2 {
			return fmt.Errorf("unexpected response count: create redistribute task \"%s\" response parts count=%d", task.ID, len(resp.Responses))
		}
		if resp.Responses[0].GetResponseRange().Count > 0 {
			return fmt.Errorf("could not create redistribute task: task \"%s\" for key range \"%s\" already exists", resp.Responses[0].GetResponseRange().Kvs[0].Value, task.KeyRangeId)
		}
		if resp.Responses[1].GetResponseRange().Count == 0 {
			return fmt.Errorf("could not create redistribute task: redistribute task with ID \"%s\" already exists in QDB", task.ID)
		}
		return fmt.Errorf("could not create redistribute task: tx precondition failed, reason unknown")

	}
	return nil
}

// TODO: unit tests
func (q *EtcdQDB) UpdateRedistributeTask(ctx context.Context, task *RedistributeTask) error {
	spqrlog.Zero.Trace().
		Str("id", task.ID).
		Msg("etcdqdb: update redistribute task")

	taskJson, err := json.Marshal(task)
	if err != nil {
		return err
	}

	resp, err := q.cli.Txn(ctx).If(clientv3util.KeyExists(redistributeTaskNodePath(task.ID))).Then(clientv3.OpPut(redistributeTaskNodePath(task.ID), string(taskJson))).Commit()
	if err != nil {
		return fmt.Errorf("could not update redistribute task: error executing transaction: %s", err)
	}
	if !resp.Succeeded {
		return fmt.Errorf("could not update redistribute task: redistribute task with ID \"%s\" doesn't exist in QDB", task.ID)
	}
	return nil
}

// TODO: unit tests
func (q *EtcdQDB) DropRedistributeTask(ctx context.Context, task *RedistributeTask) error {
	spqrlog.Zero.Trace().
		Str("id", task.ID).
		Msg("etcdqdb: remove redistribute task")

	_, err := q.cli.Txn(ctx).Then(clientv3.OpDelete(redistributeTaskNodePath(task.ID)), clientv3.OpDelete(keyRangeRedistributeTaskNodePath(task.KeyRangeId)), clientv3.OpDelete(redistributeTaskTaskGroupIdNodePath(task.ID))).Commit()
	return err
}

func (q *EtcdQDB) GetRedistributeTaskTaskGroupId(ctx context.Context, id string) (string, error) {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: get redistribute task task group id")

	resp, err := q.cli.Get(ctx, redistributeTaskTaskGroupIdNodePath(id))
	if err != nil {
		return "", err
	}
	if resp.Count == 0 {
		return "", nil
	}
	return string(resp.Kvs[0].Value), nil
}

func (q *EtcdQDB) GetKeyRangeRedistributeTaskId(ctx context.Context, keyRangeId string) (string, error) {
	spqrlog.Zero.Trace().
		Str("key range id", keyRangeId).
		Msg("etcdqdb: get redistribute task of the key range")

	resp, err := q.cli.Get(ctx, keyRangeRedistributeTaskNodePath(keyRangeId))
	if err != nil {
		return "", err
	}
	if resp.Count == 0 {
		return "", nil
	}

	return string(resp.Kvs[0].Value), nil
}

// TODO: unit tests
func (q *EtcdQDB) GetBalancerTask(ctx context.Context) (*BalancerTask, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: get balancer task")

	resp, err := q.cli.Get(ctx, balancerTaskPath)
	if err != nil {
		return nil, err
	}

	if len(resp.Kvs) == 0 {
		return nil, nil
	}

	var task *BalancerTask
	if err := json.Unmarshal(resp.Kvs[0].Value, &task); err != nil {
		return nil, err
	}

	return task, nil
}

// TODO: unit tests
func (q *EtcdQDB) WriteBalancerTask(ctx context.Context, task *BalancerTask) error {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: write balancer task")

	taskJson, err := json.Marshal(task)
	if err != nil {
		return err
	}

	_, err = q.cli.Put(ctx, balancerTaskPath, string(taskJson))
	return err
}

// TODO: unit tests
func (q *EtcdQDB) DropBalancerTask(ctx context.Context) error {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: remove balancer task")

	_, err := q.cli.Delete(ctx, balancerTaskPath)
	return err
}

func (q *EtcdQDB) WriteTaskGroupStatus(ctx context.Context, id string, status *TaskGroupStatus) error {
	spqrlog.Zero.Trace().
		Str("task group ID", id).
		Str("state", status.State).
		Str("msg", status.Message).
		Msg("etcdqdb: write task group status")

	status.UpdatedAt = time.Now()
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	_, err = q.cli.Put(ctx, taskGroupStatusNodePath(id), string(data))
	return err
}

func (q *EtcdQDB) GetTaskGroupStatus(ctx context.Context, id string) (*TaskGroupStatus, error) {
	spqrlog.Zero.Trace().
		Str("task group ID", id).
		Msg("etcdqdb: get task group status")

	resp, err := q.cli.Get(ctx, taskGroupStatusNodePath(id))
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	var status *TaskGroupStatus
	if err = json.Unmarshal(resp.Kvs[0].Value, &status); err != nil {
		return nil, err
	}
	return status, err
}

func (q *EtcdQDB) GetAllTaskGroupStatuses(ctx context.Context) (map[string]*TaskGroupStatus, error) {
	spqrlog.Zero.Trace().
		Msg("etcdqdb: get task groups statuses")

	resp, err := q.cli.Get(ctx, taskGroupStatusesNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	res := make(map[string]*TaskGroupStatus)
	for _, kv := range resp.Kvs {
		var status *TaskGroupStatus
		if err = json.Unmarshal(kv.Value, &status); err != nil {
			return nil, err
		}
		_, id := path.Split(string(kv.Key))
		res[id] = status
	}
	return res, err
}

// ==============================================================================
//                              KEY RANGE MOVES
// ==============================================================================

// TODO : unit tests
func (q *EtcdQDB) ListKeyRangeMoves(ctx context.Context) ([]*MoveKeyRange, error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: list move key range operations")
	t := time.Now()

	resp, err := q.cli.Get(ctx, keyRangeMovesNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	moves := make([]*MoveKeyRange, 0, len(resp.Kvs))
	ids := make([]string, 0, len(resp.Kvs))

	for _, kv := range resp.Kvs {
		// XXX: multi-column routing schemas
		// A sharding krMove currently supports only one column
		var krMove *MoveKeyRange
		err := json.Unmarshal(kv.Value, &krMove)
		if err != nil {
			return nil, err
		}

		moves = append(moves, krMove)
		ids = append(ids, krMove.KeyRangeID)
	}

	spqrlog.Zero.Trace().
		Strs("ids", ids).
		Msg("etcdqdb: list move key range operations")
	statistics.RecordQDBOperation("ListKeyRangeMoves", time.Since(t))
	return moves, nil
}

// TODO : unit tests
func (q *EtcdQDB) RecordKeyRangeMove(ctx context.Context, m *MoveKeyRange) error {
	spqrlog.Zero.Trace().
		Str("id", m.MoveId).
		Msg("etcdqdb: add move key range operation")
	t := time.Now()

	rawMoveKeyRange, err := json.Marshal(m)

	if err != nil {
		return err
	}
	resp, err := q.cli.Put(ctx, keyRangeMovesNodePath(m.MoveId), string(rawMoveKeyRange))
	if err != nil {
		return err
	}

	spqrlog.Zero.Trace().
		Interface("response", resp).
		Msg("etcdqdb: add move key range operation")

	statistics.RecordQDBOperation("RecordKeyRangeMove", time.Since(t))
	return nil
}

// TODO : unit tests
func (q *EtcdQDB) UpdateKeyRangeMoveStatus(ctx context.Context, moveId string, s MoveKeyRangeStatus) error {
	spqrlog.Zero.Trace().
		Str("id", moveId).
		Msg("etcdqdb: update key range move status")
	t := time.Now()

	resp, err := q.cli.Get(ctx, keyRangeMovesNodePath(moveId))
	if err != nil {
		return err
	}
	if resp.Count == 0 {
		return fmt.Errorf("failed to update key range move status: key range move \"%s\" not found", moveId)
	}
	var moveKr MoveKeyRange
	if err := json.Unmarshal(resp.Kvs[0].Value, &moveKr); err != nil {
		return err
	}
	moveKr.Status = s
	rawMoveKeyRange, err := json.Marshal(moveKr)

	if err != nil {
		return err
	}
	respModify, err := q.cli.Put(ctx, keyRangeMovesNodePath(moveKr.MoveId), string(rawMoveKeyRange))
	if err != nil {
		return err
	}

	spqrlog.Zero.Trace().
		Interface("response", respModify).
		Msg("etcdqdb: update status of move key range operation")

	statistics.RecordQDBOperation("RecordKeyRangeMove", time.Since(t))
	return nil
}

func (q *EtcdQDB) DeleteKeyRangeMove(ctx context.Context, moveId string, force bool) error {
	spqrlog.Zero.Trace().
		Str("id", moveId).
		Msg("etcdqdb: delete key range move")
	t := time.Now()

	if force {
		_, err := q.cli.Delete(ctx, keyRangeMovesNodePath(moveId))
		statistics.RecordQDBOperation("DeleteKeyRangeMove", time.Since(t))
		return err
	}
	resp, err := q.cli.Get(ctx, keyRangeMovesNodePath(moveId))
	if err != nil {
		return err
	}
	if resp.Count == 0 {
		return fmt.Errorf("failed to delete key range move: key range move \"%s\" not found", moveId)
	}
	var moveKr MoveKeyRange
	if err := json.Unmarshal(resp.Kvs[0].Value, &moveKr); err != nil {
		return err
	}
	if moveKr.Status != MoveKeyRangeComplete {
		return fmt.Errorf("cannot remove non-completed key range move")
	}
	txResp, err := q.cli.Txn(ctx).If(clientv3.Compare(clientv3.Version(keyRangeMovesNodePath(moveId)), "=", resp.Kvs[0].Version)).Then(clientv3.OpDelete(keyRangeMovesNodePath(moveId))).Commit()

	if err != nil {
		return err
	}

	if !txResp.Succeeded {
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "key range move updated concurrently")
	}

	statistics.RecordQDBOperation("DeleteKeyRangeMove", time.Since(t))
	return nil
}

func (q *EtcdQDB) AlterSequenceAttach(ctx context.Context, seqName string, relationFQN *rfqn.RelationFQN, colName string) error {

	resp, err := q.cli.Put(ctx, columnSequenceMappingNodePath(relationFQN, colName), seqName)
	spqrlog.Zero.Trace().
		Str("column", colName).
		Interface("response", resp).
		Err(err).
		Msg("etcdqdb: attach column to sequence")
	return err
}

func (q *EtcdQDB) AlterSequenceDetachRelation(ctx context.Context, relationFQN *rfqn.RelationFQN) error {

	resp, err := q.cli.Delete(ctx, relationSequenceMappingNodePath(relationFQN), clientv3.WithPrefix())
	spqrlog.Zero.Trace().
		Str("relation", relationFQN.RelationName).
		Interface("response", resp).
		Err(err).
		Msg("etcdqdb: detach relation from sequence")
	return err
}

func (q *EtcdQDB) GetRelationSequence(ctx context.Context, relationFQN *rfqn.RelationFQN) (map[string]string, error) {

	key := relationSequenceMappingNodePath(relationFQN)
	resp, err := q.cli.Get(ctx, key, clientv3.WithPrefix())

	spqrlog.Zero.Trace().
		Str("relationFQN", relationFQN.RelationName).
		Interface("response", resp).
		Err(err).
		Msg("etcdqdb: get column sequence")

	if err != nil {
		return nil, err
	}

	ret := map[string]string{}
	for _, kv := range resp.Kvs {
		_, colName := path.Split(string(kv.Key))
		ret[colName] = string(kv.Value)
	}

	return ret, nil
}

func (q *EtcdQDB) GetSequenceRelations(ctx context.Context, seqName string) ([]*rfqn.RelationFQN, error) {
	spqrlog.Zero.Trace().
		Str("seqName", seqName).
		Msg("etcdqdb: get columns attached to a sequence")
	resp, err := q.cli.Get(ctx, columnSequenceMappingNamespace, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	rels := []*rfqn.RelationFQN{}
	for _, kv := range resp.Kvs {
		if string(kv.Value) != seqName {
			continue
		}

		s := strings.Split(string(kv.Key), "/")
		relName := s[len(s)-2]
		rels = append(rels, &rfqn.RelationFQN{RelationName: relName})
	}

	return rels, nil
}

// ==============================================================================
//                                 SEQUENCES
// ==============================================================================

func (q *EtcdQDB) CreateSequence(_ context.Context, seqName string, initialValue int64) ([]QdbStatement, error) {
	spqrlog.Zero.Trace().
		Str("sequence", seqName).
		Msg("etcdqdb: add sequence")
	key := sequenceNodePath(seqName)
	return []QdbStatement{
		NewQdbStatement(CmdPut, key, fmt.Sprintf("%d", initialValue)).
			WithCondition(ConditionKeyAbsent, key, "", fmt.Sprintf("sequence \"%s\"", seqName)),
	}, nil
}

func (q *EtcdQDB) CheckSequence(ctx context.Context, seqName string) (bool, error) {
	key := sequenceNodePath(seqName)
	resp, err := q.cli.Get(ctx, key)
	if err != nil {
		return false, err
	}
	if len(resp.Kvs) == 1 {
		return true, nil
	}
	if len(resp.Kvs) > 1 {
		return false, spqrerror.Newf(spqrerror.SPQR_METADATA_CORRUPTION,
			"multiple sequence entries (%s) expected exactly one", seqName)
	}
	return false, nil
}

func (q *EtcdQDB) DropSequence(ctx context.Context, seqName string, force bool) error {
	spqrlog.Zero.Trace().
		Str("sequence", seqName).
		Bool("force", force).
		Msg("etcdqdb: drop sequence")

	key := sequenceNodePath(seqName)
	_, err := q.cli.Delete(ctx, key)
	return err
}

func (q *EtcdQDB) ListSequences(ctx context.Context) ([]string, error) {

	resp, err := q.cli.Get(ctx, sequenceNamespace, clientv3.WithPrefix())
	spqrlog.Zero.Trace().
		Interface("response", resp).Err(err).Msg("etcdqdb: list all sequences")

	if err != nil {
		return nil, err
	}

	var ret []string

	for _, e := range resp.Kvs {
		ret = append(ret, strings.TrimPrefix(string(e.Key), sequenceNamespace))
	}

	sort.Strings(ret)

	return ret, nil
}

func (q *EtcdQDB) NextRange(ctx context.Context, seqName string, rangeSize uint64) (*SequenceIdRange, error) {
	spqrlog.Zero.Trace().Str("seqName", seqName).Uint64("size", rangeSize).Msg("etcdqdb: next id ranges")

	id := sequenceNodePath(seqName)
	backoff := retry.WithFullJitter(retry.WithCappedDuration(50*time.Millisecond, retry.NewExponential(time.Millisecond)))
	return retry.DoValue(ctx, backoff, func(ctx context.Context) (*SequenceIdRange, error) {
		resp, err := q.cli.Get(ctx, id)
		if err != nil {
			return nil, err
		}

		var current, revision int64
		if len(resp.Kvs) != 0 {
			current, err = strconv.ParseInt(string(resp.Kvs[0].Value), 10, 64)
			if err != nil {
				return nil, err
			}
			revision = resp.Kvs[0].ModRevision
		}

		idRange, err := NewRangeBySize(current+1, rangeSize)
		if err != nil {
			return nil, fmt.Errorf("invalid id-range request: current=%d, request for=%d", current+1, rangeSize)
		}

		txn, err := q.cli.Txn(ctx).If(
			clientv3.Compare(clientv3.ModRevision(id), "=", revision),
			// Older coordinators write unconditionally while holding the global mutex.
			clientv3util.KeyMissing(sequenceSpace+"/").WithPrefix(),
		).Then(clientv3.OpPut(id, strconv.FormatInt(idRange.Right, 10))).Commit()
		if err != nil {
			return nil, err
		}
		if !txn.Succeeded {
			return nil, retry.RetryableError(fmt.Errorf("concurrent allocation for sequence %q", seqName))
		}
		return idRange, nil
	})
}

func (q *EtcdQDB) CurrVal(ctx context.Context, seqName string) (int64, error) {
	spqrlog.Zero.Trace().Str("seqName", seqName).Msg("etcdqdb: curr val")

	id := sequenceNodePath(seqName)
	sess, err := concurrency.NewSession(q.cli)
	if err != nil {
		return -1, err
	}
	defer closeSession(sess)

	resp, err := q.cli.Get(ctx, id)
	if err != nil {
		return -1, err
	}

	var nextval int64
	switch resp.Count {
	case 1:
		var err error
		nextval, err = strconv.ParseInt(string(resp.Kvs[0].Value), 10, 64)
		if err != nil {
			return -1, err
		}
	default:
	}

	return nextval, err
}

func packEtcdCommands(operations []QdbStatement) ([]clientv3.Op, []clientv3.Cmp, error) {
	operations, err := normalizeStatements(operations)
	if err != nil {
		return nil, nil, err
	}

	ops := make([]clientv3.Op, 0, len(operations))
	conditions := make([]clientv3.Cmp, 0)
	for _, v := range operations {
		etcdOp, err := qdbCmdToEtcd(v.Cmd)
		if err != nil {
			return nil, nil, err
		}
		for _, cond := range v.Conditions {
			etcdCond, err := qdbConditionToEtcd(cond)
			if err != nil {
				return nil, nil, err
			}
			conditions = append(conditions, etcdCond)
		}
		ops = append(ops, etcdOp)
	}
	return ops, conditions, nil
}

func qdbCmdToEtcd(cmd QdbCmd) (clientv3.Op, error) {
	switch cmd.Type {
	case CmdPut:
		val, ok := cmd.Value.(string)
		if !ok {
			return clientv3.Op{}, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "incorrect value type %T for CMD_PUT, string is expected", cmd.Value)
		}
		return clientv3.OpPut(cmd.Key, val), nil
	case CmdDelete:
		return clientv3.OpDelete(cmd.Key), nil
	default:
		return clientv3.Op{}, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "malformed operation type: %d", cmd.Type)
	}
}

func qdbConditionToEtcd(cond QdbCondition) (clientv3.Cmp, error) {
	switch cond.Type {
	case ConditionKeyAbsent:
		return clientv3util.KeyMissing(cond.Key), nil
	case ConditionKeyPresent:
		return clientv3util.KeyExists(cond.Key), nil
	case ConditionKeyEqual:
		val, ok := cond.Value.(string)
		if !ok {
			return clientv3.Cmp{}, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "incorrect value type %T for CONDITION_KEY_EQUAL, string is expected", cond.Value)
		}
		return clientv3.Compare(clientv3.Value(transactionRequest), "=", val), nil
	default:
		return clientv3.Cmp{}, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "malformed condition type: %d", cond.Type)
	}
}

func (q *EtcdQDB) ExecNoTransaction(ctx context.Context, operations []QdbStatement) error {
	ops, conditions, err := packEtcdCommands(operations)
	if err != nil {
		return err
	}

	return execute(operations, q.cli.Txn(ctx), conditions, ops)
}

func (q *EtcdQDB) CommitTransaction(ctx context.Context, transaction *QdbTransaction) error {
	if transaction == nil {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "cant't commit empty transaction")
	}
	if err := transaction.Validate(); err != nil {
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid transaction %s: %w", transaction.Id(), err)
	}
	cmds := transaction.commands
	cmds = append(cmds,
		NewQdbStatement(CmdDelete, transactionRequest, "").
			WithCondition(ConditionKeyEqual, transactionRequest, transaction.transactionId.String(), "transaction id"),
	)
	ops, conditions, err := packEtcdCommands(cmds)
	if err != nil {
		return err
	}

	return execute(cmds, q.cli.Txn(ctx), conditions, ops)
}

func (q *EtcdQDB) BeginTransaction(ctx context.Context, transaction *QdbTransaction) error {
	if transaction == nil {
		return fmt.Errorf("cant't begin empty transaction")
	}
	_, err := q.cli.Put(ctx, transactionRequest, transaction.transactionId.String())
	return err
}

// ==============================================================================
//                               TASK STATE
// ==============================================================================

func (q *EtcdQDB) TryTaskGroupLock(ctx context.Context, tgId string, holder string) error {
	spqrlog.Zero.Trace().
		Str("id", tgId).
		Msg("etcdqdb: try task group lock")

	leaseGrantResp, err := q.cli.Grant(ctx, TaskGroupLeaseTTL)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease grant failed")
		return err
	}

	// KeepAlive attempts to keep the given lease alive forever. If the keepalive responses posted
	// to the channel are not consumed promptly the channel may become full. When full, the lease
	// client will continue sending keep alive requests to the etcd server, but will drop responses
	// until there is capacity on the channel to send more responses.

	keepAliveCh, err := q.cli.KeepAlive(ctx, leaseGrantResp.ID)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease keep alive failed")
		return err
	}

	// okay, we acquired lock, time to spawn keep alive channel
	go func() {
		for resp := range keepAliveCh {
			spqrlog.Zero.Debug().
				Str("task group id", tgId).
				Uint64("raft-term", resp.RaftTerm).
				Int64("lease-id", int64(resp.ID)).
				Msg("etcd keep alive channel")

			if config.CoordinatorConfig().EnableICP {
				if err := icp.CheckControlPoint(nil, icp.EtcdKeepALiveCP); err != nil {
					spqrlog.Zero.Info().Str("cp", icp.EtcdKeepALiveCP).Err(err).Msg("got error from icp, revoke lease")
					_, _ = q.cli.Revoke(ctx, leaseGrantResp.ID)
				}
			}
		}
	}()

	if holder == "" {
		holder = "no_holder_id"
	}
	tx := q.cli.Txn(ctx).If(clientv3util.KeyMissing(taskGroupLockNodePath(tgId))).Then(clientv3.OpPut(taskGroupLockNodePath(tgId), holder, clientv3.WithLease(clientv3.LeaseID(leaseGrantResp.ID))))
	stat, err := tx.Commit()
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: failed to commit task group lock")
		return err
	}

	if !stat.Succeeded {
		_, err := q.cli.Revoke(ctx, leaseGrantResp.ID)
		if err != nil {
			return err
		}
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "lock is already taken")
	}

	return nil
}

func (q *EtcdQDB) CheckTaskGroupLocked(ctx context.Context, tgId string) (bool, error) {
	spqrlog.Zero.Trace().
		Str("id", tgId).
		Msg("etcdqdb: check for group lock")
	resp, err := q.cli.Get(ctx, taskGroupLockNodePath(tgId), clientv3.WithCountOnly())
	if err != nil {
		return false, err
	}
	return resp.Count == 1, nil
}

func (q *EtcdQDB) DropTaskGroupLock(ctx context.Context, tgId string) error {
	spqrlog.Zero.Trace().
		Str("id", tgId).
		Msg("etcdqdb: drop task group lock")

	_, err := q.cli.Delete(ctx, taskGroupLockNodePath(tgId))

	return err
}

func (q *EtcdQDB) LockRedistributeTask(ctx context.Context, id, holder string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: lock redistribute task")

	leaseGrantResp, err := q.cli.Grant(ctx, TaskGroupLeaseTTL)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease grant failed")
		return err
	}

	// KeepAlive attempts to keep the given lease alive forever. If the keepalive responses posted
	// to the channel are not consumed promptly the channel may become full. When full, the lease
	// client will continue sending keep alive requests to the etcd server, but will drop responses
	// until there is capacity on the channel to send more responses.

	keepAliveCh, err := q.cli.KeepAlive(ctx, leaseGrantResp.ID)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: lease keep alive failed")
		return err
	}

	if holder == "" {
		holder = "no_holder_id"
	}
	tx := q.cli.Txn(ctx).If(clientv3util.KeyMissing(redistributeTaskLockNodePath(id))).Then(clientv3.OpPut(redistributeTaskLockNodePath(id), holder, clientv3.WithLease(clientv3.LeaseID(leaseGrantResp.ID))))
	stat, err := tx.Commit()
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("etcdqdb: failed to commit redistribute task lock")
		return err
	}

	if !stat.Succeeded {
		_, err := q.cli.Revoke(ctx, leaseGrantResp.ID)
		if err != nil {
			return err
		}
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "lock is already taken")
	}

	// okay, we acquired lock, time to spawn keep alive channel
	go func() {
		for resp := range keepAliveCh {
			spqrlog.Zero.Debug().
				Str("redistribute task id", id).
				Uint64("raft-term", resp.RaftTerm).
				Int64("lease-id", int64(resp.ID)).
				Msg("etcd keep alive channel")
		}
	}()

	return nil
}

func (q *EtcdQDB) DropRedistributeTaskLock(ctx context.Context, id string) error {
	spqrlog.Zero.Trace().
		Str("id", id).
		Msg("etcdqdb: drop redistribute task lock")

	_, err := q.cli.Delete(ctx, redistributeTaskLockNodePath(id))
	return err
}

func (q *EtcdQDB) SetTxMetaStorage(ctx context.Context, shards []string) error {
	spqrlog.Zero.Debug().Strs("shards", shards).Msg("etcdqdb: set two-phase transactions metadata storage")

	shardsBytes, err := json.Marshal(shards)
	if err != nil {
		return err
	}
	resp, err := q.cli.Txn(ctx).If(clientv3util.KeyMissing(twoPhaseTxMetaStoragePath)).Then(clientv3.OpPut(twoPhaseTxMetaStoragePath, string(shardsBytes))).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return fmt.Errorf("re-setting transaction metadata storage is currently forbidden")
	}
	return nil
}

func (q *EtcdQDB) GetTxMetaStorage(ctx context.Context) (shards []string, err error) {
	spqrlog.Zero.Trace().Msg("etcdqdb: get two-phase transactions metadata storage")

	resp, err := q.cli.Get(ctx, twoPhaseTxMetaStoragePath)
	if err != nil {
		return
	}
	if resp.Count == 0 {
		return []string{}, nil
	}
	err = json.Unmarshal(resp.Kvs[0].Value, &shards)
	return
}
