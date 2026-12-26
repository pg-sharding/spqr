package qdb_test

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/stretchr/testify/assert"
)

const MemQDBPath = ""

var mockDistribution = &qdb.Distribution{
	ID: "123",
}
var mockShard = &qdb.Shard{
	ID:       "shard_id",
	RawHosts: []string{"host1", "host2"},
}
var mockKeyRange = &qdb.KeyRange{
	LowerBound:     [][]byte{{1, 2}},
	ShardID:        mockShard.ID,
	KeyRangeID:     "key_range_id",
	DistributionId: "123",
}
var mockRouter = &qdb.Router{
	Address: "address",
	ID:      "router_id",
	State:   qdb.CLOSED,
}
var mockDataTransferTransaction = &qdb.DataTransferTransaction{
	ToShardId:   mockShard.ID,
	FromShardId: mockShard.ID,
	Status:      "fake_st",
}

func TestMemQDBClearTxStatuses(t *testing.T) {
	memqdb, err := qdb.NewMemQDB("")
	if !assert.NoError(t, err) {
		return
	}

	memqdb.State.TwoPhaseTx = map[string]*qdb.TwoPCInfo{
		"planned":    {Gid: "planned", State: qdb.TwoPhaseInitState},
		"committing": {Gid: "committing", State: qdb.TwoPhaseP1},
		"committed":  {Gid: "committed", State: qdb.TwoPhaseP2},
		"rejected":   {Gid: "rejected", State: qdb.TwoPhaseP2Rejected},
	}

	cleared, err := memqdb.ClearTxStatuses(context.Background(), false, nil)
	assert.NoError(t, err)
	assert.ElementsMatch(t, []string{"committed", "rejected"}, cleared)
	assert.Len(t, memqdb.State.TwoPhaseTx, 2)
	assert.Contains(t, memqdb.State.TwoPhaseTx, "planned")
	assert.Contains(t, memqdb.State.TwoPhaseTx, "committing")
	assert.NotContains(t, memqdb.State.TwoPhaseTx, "committed")
	assert.NotContains(t, memqdb.State.TwoPhaseTx, "rejected")

	cleared, err = memqdb.ClearTxStatuses(context.Background(), true, []string{"planned"})
	assert.NoError(t, err)
	assert.Equal(t, []string{"planned"}, cleared)
	assert.Len(t, memqdb.State.TwoPhaseTx, 1)
	assert.Contains(t, memqdb.State.TwoPhaseTx, "committing")

	cleared, err = memqdb.ClearTxStatuses(context.Background(), true, nil)
	assert.NoError(t, err)
	assert.Equal(t, []string{"committing"}, cleared)
	assert.Empty(t, memqdb.State.TwoPhaseTx)
}

func TestMemQDBGetShardReturnsShardNotFound(t *testing.T) {
	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(t, err)

	_, err = memqdb.GetShard(context.TODO(), "missing-shard")

	var spErr *spqrerror.SpqrError
	if assert.ErrorAs(t, err, &spErr) {
		assert.Equal(t, spqrerror.SPQR_NO_DATASHARD, spErr.ErrorCode)
		assert.Equal(t, "Shard \"missing-shard\" not found.", spErr.Error())
		assert.Equal(t, "Run 'SHOW shards' to see all configured shards.", spErr.ErrHint)
	}
}

func TestMemQDBDropMissingUniqueIndex(t *testing.T) {
	memqdb, err := qdb.NewMemQDB("")
	if !assert.NoError(t, err) {
		return
	}

	err = memqdb.DropUniqueIndex(context.Background(), "missing_index")
	var spErr *spqrerror.SpqrError
	if assert.ErrorAs(t, err, &spErr) {
		assert.Equal(t, spqrerror.SPQR_OBJECT_NOT_EXIST, spErr.ErrorCode)
		assert.Equal(t, `unique index "missing_index" not found`, spErr.Error())
		assert.Empty(t, spErr.ErrHint)
	}
}

// must run with -race
func TestMemqdbRacing(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	var wg sync.WaitGroup
	ctx := context.TODO()

	methods := []func(){
		func() {
			stmts, err := memqdb.CreateDistribution(ctx, mockDistribution)
			assert.NoError(err)
			if err := memqdb.ExecNoTransaction(ctx, stmts); err != nil {
				assert.EqualError(err, `distribution "123" already exists`)
			}
		},
		func() {
			if stmts, err := memqdb.CreateKeyRange(ctx, mockKeyRange); err == nil {
				_ = memqdb.ExecNoTransaction(ctx, stmts)
			}
		},
		func() { _ = memqdb.AddRouter(ctx, mockRouter) },
		func() { _ = memqdb.AddShard(ctx, mockShard) },
		func() {
			_ = memqdb.RecordTransferTx(ctx, mockDataTransferTransaction.FromShardId, mockDataTransferTransaction)
		},
		func() { _, _ = memqdb.ListDistributions(ctx) },
		func() { _, _ = memqdb.ListAllKeyRanges(ctx) },
		func() { _, _ = memqdb.ListRouters(ctx) },
		func() { _, _ = memqdb.ListShards(ctx) },
		func() { _, _ = memqdb.GetKeyRange(ctx, mockKeyRange.KeyRangeID) },
		func() { _, _ = memqdb.GetShard(ctx, mockShard.ID) },
		func() { _, _ = memqdb.GetTransferTx(ctx, mockDataTransferTransaction.FromShardId) },
		func() { _ = memqdb.ShareKeyRange(mockKeyRange.KeyRangeID) },
		func() {
			stmts, _ := memqdb.DropKeyRange(ctx, mockKeyRange.KeyRangeID)
			_ = memqdb.ExecNoTransaction(ctx, stmts)
		},
		func() { _ = memqdb.DropKeyRangeAll(ctx) },
		func() { _ = memqdb.RemoveTransferTx(ctx, mockDataTransferTransaction.FromShardId) },
		func() {
			_, _ = memqdb.LockKeyRange(ctx, mockKeyRange.KeyRangeID)
			_ = memqdb.UnlockKeyRange(ctx, mockKeyRange.KeyRangeID)
		},
		func() { _, _ = memqdb.UpdateKeyRange(ctx, mockKeyRange) },
		func() { _ = memqdb.DeleteRouter(ctx, mockRouter.ID) },
		func() {
			tran1, err := qdb.NewTransaction()
			if err != nil {
				panic("can't create transaction structure (begin transaction test)!")
			}
			_ = memqdb.BeginTransaction(ctx, tran1)
		},
		func() {
			commands := []qdb.QdbStatement{
				{Cmd: qdb.QdbCmd{Type: qdb.CmdPut, Key: mockDistribution.ID, Value: mockDistribution}, Extension: qdb.MapDistributions},
			}
			_ = memqdb.ExecNoTransaction(ctx, commands)
		},
		func() {
			tran, err := qdb.NewTransaction()
			if err != nil {
				panic("can't create transaction structure (commit transaction test)!")
			}
			commands := []qdb.QdbStatement{
				{Cmd: qdb.QdbCmd{Type: qdb.CmdPut, Key: mockDistribution.ID, Value: mockDistribution}, Extension: qdb.MapDistributions},
			}
			err = tran.Append(commands)
			if err != nil {
				panic("fail append commands to transaction!")
			}
			err = memqdb.BeginTransaction(ctx, tran)
			if err != nil {
				panic("can't begin transaction!")
			}
			_ = memqdb.ExecNoTransaction(ctx, commands)
		},
		func() { _, _ = memqdb.CheckSequence(ctx, "testSeq") },
	}
	for range 1000 {
		for _, m := range methods {
			wg.Add(1)
			go func(m func()) {
				m()
				wg.Done()
			}(m)
		}
		wg.Wait()

	}
	wg.Wait()
}

func TestDistributions(t *testing.T) {

	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	chunk, err = memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds2", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	assert.NoError(err)

	relation := &qdb.DistributedRelation{
		Name: "r1",
		DistributionKey: []qdb.DistributionKeyEntry{
			{
				Column:       "c1",
				HashFunction: "",
			},
		},
	}
	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds1", []*qdb.DistributedRelation{
		relation,
	}))
	qualifiedName := relation.QualifiedName()
	ds, err := memqdb.GetRelationDistribution(ctx, qualifiedName)
	assert.NoError(err)
	assert.Equal(ds.ID, "ds1")
	assert.Contains(ds.Relations, relation.Name)
	assert.Equal(ds.Relations[relation.Name], relation)

	assert.Error(memqdb.AlterDistributionAttach(ctx, "ds2", []*qdb.DistributedRelation{
		relation,
	}))

	stmts, err := memqdb.AlterDistributionDetach(ctx, "ds1", &rfqn.RelationFQN{RelationName: "r1"})
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
	_, err = memqdb.GetRelationDistribution(ctx, qualifiedName)
	assert.Error(err)

	ds, err = memqdb.GetDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NotContains(ds.Relations, relation.Name)

	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds2", []*qdb.DistributedRelation{
		relation,
	}))

	ds, err = memqdb.GetRelationDistribution(ctx, qualifiedName)
	assert.NoError(err)
	assert.Equal(ds.ID, "ds2")
	assert.Contains(ds.Relations, relation.Name)
	assert.Equal(ds.Relations[relation.Name], relation)

	oldDs, err := memqdb.GetDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NotContains(oldDs.Relations, relation.Name)
}

func TestMemQDB_GetNotAttachedRelationDistribution(t *testing.T) {
	assert := assert.New(t)

	memQDB, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memQDB.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memQDB.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	_, err = memQDB.GetRelationDistribution(ctx, &rfqn.RelationFQN{RelationName: "rel"})
	assert.Error(err)
}

func TestMemQDB_GetAbsentDistribution(t *testing.T) {
	assert := assert.New(t)

	memQDB, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	_, err = memQDB.GetDistribution(ctx, "absent")
	assert.Error(err)
}

func TestDropReferenceRelation(t *testing.T) {

	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()
	referenceRelation := &qdb.ReferenceRelation{
		TableName:             "test2",
		SchemaVersion:         1,
		ColumnSequenceMapping: map[string]string{"id": "test2_id"},
		ShardIDs:              []string{"sh1", "sh2"},
	}
	stmts, err := memqdb.CreateReferenceRelation(ctx, referenceRelation)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
	stmts, err = memqdb.DropReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "test2"})
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
	_, err = memqdb.GetReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "test2"})
	assert.Error(err)
	assert.Equal(0, len(memqdb.State.Sequences))
	assert.Equal(0, len(memqdb.State.ColumnSequence))
	assert.Equal(0, len(memqdb.State.SequenceToValues))
	assert.Equal(0, len(memqdb.State.ReferenceRelations))
}

func TestKeyRanges(t *testing.T) {

	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	chunk, err = memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds2", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	assert.NoError(err)

	statements, err := memqdb.CreateKeyRange(ctx, &qdb.KeyRange{
		LowerBound:     [][]byte{[]byte("1111")},
		ShardID:        "sh1",
		KeyRangeID:     "krid1",
		DistributionId: "ds1",
	})
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	statements, err = memqdb.CreateKeyRange(ctx, &qdb.KeyRange{
		LowerBound:     [][]byte{[]byte("1111")},
		ShardID:        "sh1",
		KeyRangeID:     "krid2",
		DistributionId: "dserr",
	})
	assert.NoError(err)
	assert.Error(memqdb.ExecNoTransaction(ctx, statements))

	statements, err = memqdb.DropKeyRange(ctx, "nonexistentKeyRange")
	assert.NoError(err)
	assert.EqualError(memqdb.ExecNoTransaction(ctx, statements), `key range "nonexistentKeyRange" not found`)
}

func TestKeyRangeTimestamps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		is := assert.New(t)
		memqdb, err := qdb.RestoreQDB(MemQDBPath)
		is.NoError(err)
		ctx := context.Background()

		distribution, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, distribution))

		createdAt := time.Now().UTC()
		statements, err := memqdb.CreateKeyRange(ctx, &qdb.KeyRange{
			LowerBound:     [][]byte{[]byte("1111")},
			ShardID:        "sh1",
			KeyRangeID:     "krts1",
			DistributionId: "ds1",
		})
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, statements))

		kr, err := memqdb.GetKeyRange(ctx, "krts1")
		is.NoError(err)
		is.Equal(&createdAt, kr.CreatedAt)
		is.Equal(&createdAt, kr.UpdatedAt)

		time.Sleep(time.Second)
		renamedAt := time.Now().UTC()
		is.NoError(memqdb.RenameKeyRange(ctx, "krts1", "krts1-renamed"))
		kr, err = memqdb.GetKeyRange(ctx, "krts1-renamed")
		is.NoError(err)
		is.Equal(&createdAt, kr.CreatedAt)
		is.Equal(&renamedAt, kr.UpdatedAt)

		time.Sleep(time.Second)
		updatedAt := time.Now().UTC()
		kr.ShardID = "sh2"
		statements, err = memqdb.UpdateKeyRange(ctx, kr)
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, statements))
		kr, err = memqdb.GetKeyRange(ctx, "krts1-renamed")
		is.NoError(err)
		is.Equal(&createdAt, kr.CreatedAt)
		is.Equal(&updatedAt, kr.UpdatedAt)

		legacy := memqdb.State.Krs["krts1-renamed"]
		legacy.CreatedAt, legacy.UpdatedAt = nil, nil
		is.NoError(memqdb.RenameKeyRange(ctx, "krts1-renamed", "krts1-legacy"))
		kr, err = memqdb.GetKeyRange(ctx, "krts1-legacy")
		is.NoError(err)
		is.Nil(kr.CreatedAt)
		is.Equal(&updatedAt, kr.UpdatedAt)
	})
}

func Test_MemQDB_GetKeyRange(t *testing.T) {

	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	chunk, err = memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds2", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	keyRange1 := qdb.KeyRange{
		LowerBound:     [][]byte{[]byte("1111")},
		ShardID:        "sh1",
		KeyRangeID:     "krid1",
		DistributionId: "ds1",
	}
	statements, err := memqdb.CreateKeyRange(ctx, &keyRange1)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	keyRange2 := qdb.KeyRange{
		LowerBound:     [][]byte{[]byte("1111")},
		ShardID:        "sh1",
		KeyRangeID:     "krid2",
		DistributionId: "ds2",
	}
	statements, err = memqdb.CreateKeyRange(ctx, &keyRange2)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	res, _ := memqdb.GetKeyRange(ctx, keyRange1.KeyRangeID)
	assert.Equal(keyRange1.ShardID, res.ShardID)
	assert.Equal(keyRange1.KeyRangeID, res.KeyRangeID)
	assert.Equal(keyRange1.DistributionId, res.DistributionId)
	assert.Equal(keyRange1.LowerBound, res.LowerBound)

	_, err = memqdb.GetKeyRange(ctx, "krid3")
	assert.NotNil(err)
}

func TestMemQDB_CreateSequence(t *testing.T) {
	assert := assert.New(t)
	ctx := context.TODO()

	memqdb, err := qdb.NewMemQDB("")
	assert.NoError(err)

	seqExists, err := memqdb.CheckSequence(ctx, "seq")
	assert.NoError(err)
	assert.Equal(false, seqExists)
	statements, err := memqdb.CreateSequence(ctx, "seq", 0)
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)
	seqExists, err = memqdb.CheckSequence(ctx, "seq")
	assert.NoError(err)
	assert.Equal(true, seqExists)
	actual, err := memqdb.ListSequences(ctx)
	assert.NoError(err)
	assert.Equal([]string{"seq"}, actual)
}

func TestMemQDB_GetTXsReturnsSnapshot(t *testing.T) {
	ctx := context.Background()
	memqdb, err := qdb.NewMemQDB("")
	if !assert.NoError(t, err) {
		return
	}

	assert.NoError(t, memqdb.RecordTwoPhaseMembers(ctx, "gid", []string{"sh1"}))
	txs, err := memqdb.GetTXs(ctx)
	if !assert.NoError(t, err) {
		return
	}

	txs["gid"].Gid = "changed"
	txs["gid"].ShardsIDs[0] = "sh2"
	tx, err := memqdb.TXInfo(ctx, "gid")
	if assert.NoError(t, err) {
		assert.Equal(t, "gid", tx.Gid)
		assert.Equal(t, []string{"sh1"}, tx.ShardsIDs)
	}

	removed, err := memqdb.RemoveTXData(ctx, "gid")
	assert.NoError(t, err)
	assert.True(t, removed)
	assert.Contains(t, txs, "gid")
}

func TestMemQDB_NextVal(t *testing.T) {
	assert := assert.New(t)
	ctx := context.TODO()

	memqdb, err := qdb.NewMemQDB("")
	assert.NoError(err)

	statements, err := memqdb.CreateSequence(ctx, "seq", 0)
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)

	stmts, err := memqdb.AlterSequenceAttach(ctx, "seq", &rfqn.RelationFQN{RelationName: "test"}, "id")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	// Test concurrency
	var wg sync.WaitGroup
	const goroutines = 10
	const increments = 1000
	wg.Add(goroutines)

	for range goroutines {
		go func() {
			defer wg.Done()
			for range increments {
				_, err := memqdb.NextRange(ctx, "seq", 1)
				assert.NoError(err)
			}
		}()
	}

	wg.Wait()

	// Verify final value
	expectedValue := int64(goroutines*increments + 1)
	idRange, err := memqdb.NextRange(ctx, "seq", 1)
	assert.NoError(err)
	assert.Equal(expectedValue, idRange.Right)
}

func TestMemQDB_DropKeyRange(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	// Basic drop
	keyRange1 := &qdb.KeyRange{
		KeyRangeID:     "krid1",
		LowerBound:     [][]byte{[]byte("1")},
		ShardID:        "sh1",
		DistributionId: "ds1",
	}
	statements, err := memqdb.CreateKeyRange(ctx, keyRange1)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	kr1, ok := memqdb.State.Krs["krid1"]
	assert.True(ok)
	assert.Equal("krid1", kr1.KeyRangeID)
	_, ok = memqdb.State.Locks["krid1"]
	assert.True(ok)

	statements, err = memqdb.DropKeyRange(ctx, "krid1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))
	_, ok = memqdb.State.Krs["krid1"]
	assert.False(ok)
	_, ok = memqdb.State.Locks["krid1"]
	assert.False(ok)

	// Drop non-existent KR
	statements, err = memqdb.DropKeyRange(ctx, "krid1")
	assert.NoError(err)
	assert.Len(statements, 3)
	assert.EqualError(memqdb.ExecNoTransaction(ctx, statements), `key range "krid1" not found`)

	// Lock missing
	keyRange2 := &qdb.KeyRange{
		KeyRangeID:     "krid2",
		LowerBound:     [][]byte{[]byte("2")},
		ShardID:        "sh1",
		DistributionId: "ds1",
	}
	statements, err = memqdb.CreateKeyRange(ctx, keyRange2)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	delete(memqdb.State.Locks, "krid2")
	_, err = memqdb.DropKeyRange(ctx, "krid2")
	assert.Error(err)
	assert.Contains(err.Error(), "no lock in MemQDB")

	kr2, ok := memqdb.State.Krs["krid2"]
	assert.True(ok)
	assert.Equal("krid2", kr2.KeyRangeID)
	_, ok = memqdb.State.Locks["krid2"]
	assert.False(ok)

	// KR locked
	keyRange3 := &qdb.KeyRange{
		KeyRangeID:     "krid3",
		LowerBound:     [][]byte{[]byte("3")},
		ShardID:        "sh1",
		DistributionId: "ds1",
	}
	statements, err = memqdb.CreateKeyRange(ctx, keyRange3)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	kr3, ok := memqdb.State.Krs["krid3"]
	assert.True(ok)
	assert.Equal("krid3", kr3.KeyRangeID)
	lock3, ok := memqdb.State.Locks["krid3"]
	assert.True(ok)

	lock3.Lock()
	defer lock3.Unlock()
	_, err = memqdb.DropKeyRange(ctx, "krid3")
	assert.Error(err)
	assert.Contains(err.Error(), "is locked")

	_, ok = memqdb.State.Krs["krid3"]
	assert.True(ok)
}

func TestMemQDB_RenameKeyRange(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	err = memqdb.ExecNoTransaction(ctx, chunk)
	assert.NoError(err)

	initKeyRange := &qdb.KeyRange{
		KeyRangeID:     "krid1",
		LowerBound:     [][]byte{[]byte("1")},
		ShardID:        "sh1",
		DistributionId: "ds1",
	}
	statements, err := memqdb.CreateKeyRange(ctx, initKeyRange)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	_, ok := memqdb.State.Krs["krid1"]
	assert.True(ok)

	origLock := memqdb.State.Locks["krid1"]

	// Basic rename
	assert.NoError(memqdb.RenameKeyRange(ctx, "krid1", "krid2"))

	_, ok = memqdb.State.Krs["krid1"]
	assert.False(ok)
	krNew, ok := memqdb.State.Krs["krid2"]
	assert.True(ok)
	assert.Equal("krid2", krNew.KeyRangeID)
	assert.Equal([][]byte{[]byte("1")}, krNew.LowerBound)
	assert.Equal("sh1", krNew.ShardID)
	assert.Equal("ds1", krNew.DistributionId)

	_, ok = memqdb.State.Locks["krid1"]
	assert.False(ok)
	newLock, ok := memqdb.State.Locks["krid2"]
	assert.True(ok)
	assert.Equal(origLock, newLock)

	// Rename non-existent KR
	prev := maps.Clone(memqdb.State.Krs)
	assert.Error(memqdb.RenameKeyRange(ctx, "krid1", "krid3"))
	assert.Equal(prev, memqdb.State.Krs)

	// Rename to existing KR
	otherKeyRange := &qdb.KeyRange{
		KeyRangeID:     "krid3",
		LowerBound:     [][]byte{[]byte("3")},
		ShardID:        "sh1",
		DistributionId: "ds1",
	}
	statements, err = memqdb.CreateKeyRange(ctx, otherKeyRange)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, statements))

	assert.Error(memqdb.RenameKeyRange(ctx, "krid2", "krid3"))

	kr2, ok := memqdb.State.Krs["krid2"]
	assert.True(ok)
	assert.Equal("krid2", kr2.KeyRangeID)
	assert.Equal([][]byte{[]byte("1")}, kr2.LowerBound)
	kr3, ok := memqdb.State.Krs["krid3"]
	assert.True(ok)
	assert.Equal("krid3", kr3.KeyRangeID)
}

func TestRestoreQDB_EmptyPath(t *testing.T) {
	assert := assert.New(t)

	q, err := qdb.RestoreQDB("")
	assert.NoError(err)
	assert.NotNil(q)
}

func TestRestoreQDB_NonexistentFile(t *testing.T) {
	assert := assert.New(t)

	dir := t.TempDir()
	path := filepath.Join(dir, "backup.json")

	_, statErr := os.Stat(path)
	assert.Error(statErr)

	q, err := qdb.RestoreQDB(path)
	assert.NoError(err)
	assert.NotNil(q)

	_, statErr = os.Stat(path)
	assert.NoError(statErr)
}

func TestRestoreQDB_InvalidJSON(t *testing.T) {
	assert := assert.New(t)

	dir := t.TempDir()
	path := filepath.Join(dir, "backup.json")

	writeErr := os.WriteFile(path, []byte("not json"), 0o644)
	assert.NoError(writeErr)

	q, err := qdb.RestoreQDB(path)
	assert.Error(err)
	assert.Nil(q)
}

func TestRestoreQDB_ValidJSON(t *testing.T) {
	assert := assert.New(t)

	dir := t.TempDir()
	path := filepath.Join(dir, "backup.json")

	orig, err := qdb.NewMemQDB(path)
	assert.NoError(err)

	orig.State.Coordinator = "coord-1"

	data, err := json.Marshal(orig)
	assert.NoError(err)

	writeErr := os.WriteFile(path, data, 0o644)
	assert.NoError(writeErr)

	q, err := qdb.RestoreQDB(path)
	assert.NoError(err)
	assert.NotNil(q)

	assert.Equal("coord-1", q.State.Coordinator)
}

func TestDropDistribution_NonExistent(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	stmts, err := memqdb.DropDistribution(ctx, "nonexistent")
	assert.NoError(err)
	assert.Error(memqdb.ExecNoTransaction(ctx, stmts))
}

func TestDropDistribution_Empty(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	ds, err := memqdb.GetDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.Equal("ds1", ds.ID)

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	_, err = memqdb.GetDistribution(ctx, "ds1")
	assert.Error(err)
}

func TestDropDistribution_WithRelations(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	rel := &qdb.DistributedRelation{
		Name: "rel1",
		DistributionKey: []qdb.DistributionKeyEntry{
			{Column: "id", HashFunction: ""},
		},
	}
	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds1", []*qdb.DistributedRelation{rel}))

	_, err = memqdb.GetRelationDistribution(ctx, rel.QualifiedName())
	assert.NoError(err)
	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	_, err = memqdb.GetDistribution(ctx, "ds1")
	assert.Error(err)

	_, err = memqdb.GetRelationDistribution(ctx, rel.QualifiedName())
	assert.Error(err)
}

func TestDropDistribution_WithMultipleRelations(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	rel1 := &qdb.DistributedRelation{
		Name:            "rel1",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "id", HashFunction: ""}},
	}
	rel2 := &qdb.DistributedRelation{
		Name:            "rel2",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "user_id", HashFunction: "city"}},
	}
	rel3 := &qdb.DistributedRelation{
		Name:            "rel3",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "order_id", HashFunction: ""}},
	}

	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds1", []*qdb.DistributedRelation{rel1, rel2, rel3}))

	for _, rel := range []*qdb.DistributedRelation{rel1, rel2, rel3} {
		_, err = memqdb.GetRelationDistribution(ctx, rel.QualifiedName())
		assert.NoError(err)
	}

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	for _, rel := range []*qdb.DistributedRelation{rel1, rel2, rel3} {
		_, err = memqdb.GetRelationDistribution(ctx, rel.QualifiedName())
		assert.Error(err)
	}
}

func TestDropDistribution_Twice(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
	stmts, err = memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.Error(memqdb.ExecNoTransaction(ctx, stmts))
}

func TestDropDistribution_DoesNotAffectOtherDistributions(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	for _, id := range []string{"ds1", "ds2", "ds3"} {
		chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution(id, nil))
		assert.NoError(err)
		assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))
	}

	relDS2 := &qdb.DistributedRelation{
		Name:            "rel_ds2",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "id", HashFunction: ""}},
	}
	relDS3 := &qdb.DistributedRelation{
		Name:            "rel_ds3",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "id", HashFunction: ""}},
	}
	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds2", []*qdb.DistributedRelation{relDS2}))
	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds3", []*qdb.DistributedRelation{relDS3}))

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	ds2, err := memqdb.GetDistribution(ctx, "ds2")
	assert.NoError(err)
	assert.Equal("ds2", ds2.ID)

	ds3, err := memqdb.GetDistribution(ctx, "ds3")
	assert.NoError(err)
	assert.Equal("ds3", ds3.ID)

	got, err := memqdb.GetRelationDistribution(ctx, relDS2.QualifiedName())
	assert.NoError(err)
	assert.Equal("ds2", got.ID)

	got, err = memqdb.GetRelationDistribution(ctx, relDS3.QualifiedName())
	assert.NoError(err)
	assert.Equal("ds3", got.ID)
}

func TestDropDistribution_NotInListAfterDrop(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	for _, id := range []string{"ds1", "ds2"} {
		chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution(id, nil))
		assert.NoError(err)
		assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))
	}

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	dists, err := memqdb.ListDistributions(ctx)
	assert.NoError(err)

	ids := make([]string, 0, len(dists))
	for _, d := range dists {
		ids = append(ids, d.ID)
	}
	assert.NotContains(ids, "ds1")
	assert.Contains(ids, "ds2")
}

func TestDropDistribution_RelationCanBeReattachedAfterDrop(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	rel := &qdb.DistributedRelation{
		Name:            "rel1",
		DistributionKey: []qdb.DistributionKeyEntry{{Column: "id", HashFunction: ""}},
	}
	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds1", []*qdb.DistributedRelation{rel}))

	stmts, err := memqdb.DropDistribution(ctx, "ds1")
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	chunk, err = memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds2", nil))
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, chunk))

	assert.NoError(memqdb.AlterDistributionAttach(ctx, "ds2", []*qdb.DistributedRelation{rel}))

	got, err := memqdb.GetRelationDistribution(ctx, rel.QualifiedName())
	assert.NoError(err)
	assert.Equal("ds2", got.ID)
}

// Test for issue #1306
func TestDropReferenceRelation_PrefixNameBug(t *testing.T) {
	assert := assert.New(t)

	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(err)

	ctx := context.TODO()

	rrPrefixName := &qdb.ReferenceRelation{
		TableName:     "zz",
		SchemaVersion: 1,
		ShardIDs:      []string{},
	}
	rrWithPrefixName := &qdb.ReferenceRelation{
		TableName:     "zzx",
		SchemaVersion: 1,
		ShardIDs:      []string{},
	}

	stmts, err := memqdb.CreateReferenceRelation(ctx, rrPrefixName)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	stmts, err = memqdb.CreateReferenceRelation(ctx, rrWithPrefixName)
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	rrs, err := memqdb.ListReferenceRelations(ctx)
	assert.NoError(err)
	assert.Len(rrs, 2)

	stmts, err = memqdb.DropReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "zz"})
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	_, err = memqdb.GetReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "zz"})
	assert.Error(err)

	gotWithPrefixName, err := memqdb.GetReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "zzx"})
	assert.NoError(err)
	assert.Equal("zzx", gotWithPrefixName.TableName)

	stmts, err = memqdb.DropReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: "zzx"})
	assert.NoError(err)
	assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))

	rrs, err = memqdb.ListReferenceRelations(ctx)
	assert.NoError(err)
	assert.Empty(rrs)
}

// Test for issue #1306
func TestDropReferenceRelation_PrefixNameBug_BothOrders(t *testing.T) {
	t.Run("drop short then long", func(t *testing.T) {
		assert := assert.New(t)
		memqdb, err := qdb.RestoreQDB(MemQDBPath)
		assert.NoError(err)
		ctx := context.TODO()

		for _, name := range []string{"a", "ab", "abc"} {
			stmts, err := memqdb.CreateReferenceRelation(ctx, &qdb.ReferenceRelation{
				TableName: name, SchemaVersion: 1, ShardIDs: []string{},
			})
			assert.NoError(err)
			assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
		}

		for _, name := range []string{"a", "ab", "abc"} {
			stmts, err := memqdb.DropReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: name})
			assert.NoError(err)
			assert.NoError(memqdb.ExecNoTransaction(ctx, stmts), "failed to drop %s", name)
		}
		rrs, err := memqdb.ListReferenceRelations(ctx)
		assert.NoError(err)
		assert.Empty(rrs)
	})

	t.Run("drop long then short", func(t *testing.T) {
		assert := assert.New(t)
		memqdb, err := qdb.RestoreQDB(MemQDBPath)
		assert.NoError(err)
		ctx := context.TODO()

		for _, name := range []string{"a", "ab", "abc"} {
			stmts, err := memqdb.CreateReferenceRelation(ctx, &qdb.ReferenceRelation{
				TableName: name, SchemaVersion: 1, ShardIDs: []string{},
			})
			assert.NoError(err)
			assert.NoError(memqdb.ExecNoTransaction(ctx, stmts))
		}

		for _, name := range []string{"abc", "ab", "a"} {
			stmts, err := memqdb.DropReferenceRelation(ctx, &rfqn.RelationFQN{RelationName: name})
			assert.NoError(err)
			assert.NoError(memqdb.ExecNoTransaction(ctx, stmts), "failed to drop %s", name)
		}
		rrs, err := memqdb.ListReferenceRelations(ctx)
		assert.NoError(err)
		assert.Empty(rrs)
	})
}

func TestTransferCreateKeyRangeQdbCommand(t *testing.T) {

	t.Run("locked false", func(t *testing.T) {
		ctx := context.TODO()
		is := assert.New(t)
		memqdb, err := qdb.NewMemQDB("")
		is.NoError(err)
		chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, chunk))
		initKeyRange := &qdb.KeyRange{
			KeyRangeID:     "krid1",
			LowerBound:     [][]byte{[]byte("1")},
			ShardID:        "sh1",
			DistributionId: "ds1",
			Locked:         false,
		}
		statements, err := memqdb.CreateKeyRange(ctx, initKeyRange)
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, statements))

		lock, ok := memqdb.State.Locks["krid1"]
		is.True(ok)
		is.True(lock.TryLock()) // no locked key range krid1
	})

	t.Run("locked true", func(t *testing.T) {
		ctx := context.TODO()
		is := assert.New(t)
		memqdb, err := qdb.NewMemQDB("")
		is.NoError(err)
		chunk, err := memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", nil))
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, chunk))
		initKeyRange := &qdb.KeyRange{
			KeyRangeID:     "krid1",
			LowerBound:     [][]byte{[]byte("1")},
			ShardID:        "sh1",
			DistributionId: "ds1",
			Locked:         true,
		}
		statements, err := memqdb.CreateKeyRange(ctx, initKeyRange)
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, statements))

		lock, ok := memqdb.State.Locks["krid1"]
		is.True(ok)
		is.False(lock.TryLock()) // locked key range krid1
	})
}

func TestMemQDBKeyRangeVersions(t *testing.T) {
	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	assert.NoError(t, err)

	qdb.RunTestKeyRangeChangeVersion(t, memqdb)
}
