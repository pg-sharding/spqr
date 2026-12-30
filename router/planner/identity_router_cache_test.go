package planner_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/models/sequences"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/planner"
	"github.com/stretchr/testify/assert"
)

const MemQDBPath = "memqdb.json"

type delayedSequenceMgr struct {
	sequences.SequenceMgr
}

func (m delayedSequenceMgr) NextRange(ctx context.Context, seqName string, rangeSize uint64) (*qdb.SequenceIdRange, error) {
	time.Sleep(time.Millisecond)
	return m.SequenceMgr.NextRange(ctx, seqName, rangeSize)
}

func TestSequenceRangeFetchTime(t *testing.T) {
	ctx := context.Background()
	db, err := qdb.NewMemQDB(MemQDBPath)
	assert.NoError(t, err)
	statements, err := db.CreateSequence(ctx, "testSeq", 0)
	assert.NoError(t, err)
	assert.NoError(t, db.ExecNoTransaction(ctx, statements))

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
	var baseMgr sequences.SequenceMgr = lc
	var seqMgr sequences.SequenceMgr = delayedSequenceMgr{SequenceMgr: baseMgr}
	identityMgr := planner.NewIdentityRouterCache(2, &seqMgr)

	for range 3 {
		_, err := identityMgr.NextVal(ctx, "testSeq")
		assert.NoError(t, err)
	}

	stats := identityMgr.SequenceStats()
	assert.GreaterOrEqual(t, stats[0].RangeFetchTime, 2*time.Millisecond)
}

func TestStepOne(t *testing.T) {
	assert := assert.New(t)
	db, _ := qdb.NewMemQDB(MemQDBPath)
	ctx := context.TODO()
	statements, err := db.CreateSequence(ctx, "testSeq", 0)
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)

	stmts, err := db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
	})
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, stmts))

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
	var seqMngr sequences.SequenceMgr = lc
	identityMgr := planner.NewIdentityRouterCache(1, &seqMngr)
	actualNext, err := identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(1), actualNext)
	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(2), actualNext)
	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(3), actualNext)
	actualCurrent, err := lc.CurrVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(3), actualCurrent)
}

func TestStepFive(t *testing.T) {
	assert := assert.New(t)
	db, _ := qdb.NewMemQDB(MemQDBPath)
	ctx := context.TODO()
	statements, err := db.CreateSequence(ctx, "testSeq", 0)
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)

	stmts, err := db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
	})
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, stmts))

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
	var seqMngr sequences.SequenceMgr = lc
	identityMgr := planner.NewIdentityRouterCache(5, &seqMngr)
	actualNext, err := identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(1), actualNext)
	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(2), actualNext)
	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(3), actualNext)
	actualCurrent, err := lc.CurrVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(5), actualCurrent)

	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(4), actualNext)
	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(5), actualNext)
	actualCurrent, err = lc.CurrVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(5), actualCurrent)

	actualNext, err = identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(6), actualNext)
	actualCurrent, err = lc.CurrVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(10), actualCurrent)

}

func TestStepOne_concurrent(t *testing.T) {
	assert := assert.New(t)
	ctx := context.TODO()

	db, _ := qdb.NewMemQDB(MemQDBPath)
	statements, err := db.CreateSequence(ctx, "testSeq", 0)
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)

	stmts, err := db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
	})
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, stmts))

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
	var seqMngr sequences.SequenceMgr = lc
	identityMgr := planner.NewIdentityRouterCache(1, &seqMngr)

	var wg sync.WaitGroup
	const goroutines = 10
	const increments = 1000
	wg.Add(goroutines)

	for range goroutines {
		go func() {
			defer wg.Done()
			for range increments {
				_, err := identityMgr.NextVal(ctx, "testSeq")
				assert.NoError(err)
			}
		}()
	}

	wg.Wait()

	// Verify final value
	expectedValue := int64(goroutines*increments + 1)
	actual, err := identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(expectedValue, actual)
}

func TestStepFive_concurrent(t *testing.T) {
	assert := assert.New(t)
	ctx := context.TODO()

	db, _ := qdb.NewMemQDB(MemQDBPath)
	statements, err := db.CreateSequence(ctx, "testSeq", 0)
	assert.NoError(err)
	err = db.ExecNoTransaction(context.TODO(), statements)
	assert.NoError(err)

	stmts, err := db.CreateReferenceRelation(context.TODO(), &qdb.ReferenceRelation{
		TableName: "test_ref_rel",
	})
	assert.NoError(err)
	assert.NoError(db.ExecNoTransaction(ctx, stmts))

	lc := coord.NewLocalInstanceMetadataMgr(db, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
	var seqMngr sequences.SequenceMgr = lc
	identityMgr := planner.NewIdentityRouterCache(5, &seqMngr)

	var wg sync.WaitGroup
	const goroutines = 10
	const increments = 1000
	wg.Add(goroutines)

	for range goroutines {
		go func() {
			defer wg.Done()
			for range increments {
				_, err := identityMgr.NextVal(ctx, "testSeq")
				assert.NoError(err)
			}
		}()
	}

	wg.Wait()

	// Verify final value
	expectedValue := int64(goroutines*increments + 1)
	actual, err := identityMgr.NextVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(expectedValue, actual)
	actualCurrent, err := lc.CurrVal(ctx, "testSeq")
	assert.NoError(err)
	assert.Equal(int64(10005), actualCurrent)
}
