package coord

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/stretchr/testify/assert"
)

const MemQDBPath = ""

var mockShard1 = &qdb.Shard{
	ID:       "sh1",
	RawHosts: []string{"host1", "host2"},
}
var mockShard2 = &qdb.Shard{
	ID:       "sh2",
	RawHosts: []string{"host3", "host4"},
}

func prepareDB(ctx context.Context) (*qdb.MemQDB, error) {
	memqdb, err := qdb.RestoreQDB(MemQDBPath)
	if err != nil {
		return nil, err
	}
	var chunk []qdb.QdbStatement
	if chunk, err = memqdb.CreateDistribution(ctx, qdb.NewDistribution("ds1", []string{qdb.ColumnTypeInteger})); err != nil {
		return nil, err
	}
	if err = memqdb.ExecNoTransaction(ctx, chunk); err != nil {
		return nil, err
	}
	if err = memqdb.AddShard(ctx, mockShard1); err != nil {
		return nil, err
	}
	if err = memqdb.AddShard(ctx, mockShard2); err != nil {
		return nil, err
	}
	return memqdb, nil
}

func TestSplitKeyRange(t *testing.T) {

	t.Run("split fail locked", func(t *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		is.NoError(err)
		mngr := NewLocalInstanceMetadataMgr(memqdb,
			nil,
			nil,
			topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)

		var kr1 = &kr.KeyRange{
			ID:           "kr1",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(1)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     false,
		}
		err = mngr.CreateKeyRange(ctx, kr1)
		is.NoError(err)
		_, err = mngr.LockKeyRange(ctx, kr1.ID)
		is.NoError(err)

		buf := make([]byte, binary.MaxVarintLen64)
		binary.PutVarint(buf, int64(1))
		splitData := &kr.SplitKeyRange{
			Bound:      [][]byte{buf},
			SourceID:   "kr1",
			KeyRangeID: "kr2",
			SplitLeft:  true,
		}

		err = mngr.Split(ctx, splitData)
		is.EqualError(err, "failed to split key range: key range \"kr1\" is locked")
	})
	t.Run("split happy path", func(t *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		is.NoError(err)
		mngr := NewLocalInstanceMetadataMgr(memqdb,
			nil,
			nil,
			topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)

		var kr1 = &kr.KeyRange{
			ID:           "kr1",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(1)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     false,
			Version:      1,
		}
		err = mngr.CreateKeyRange(ctx, kr1)
		is.NoError(err)

		buf := make([]byte, binary.MaxVarintLen64)
		binary.PutVarint(buf, int64(5))
		splitData := &kr.SplitKeyRange{
			Bound:      [][]byte{buf},
			SourceID:   "kr1",
			KeyRangeID: "kr2",
			SplitLeft:  false,
		}

		err = mngr.Split(ctx, splitData)
		is.NoError(err)
		actual, err := mngr.ListAllKeyRanges(ctx)
		is.NoError(err)
		expected := []kr.KeyRange{
			*kr1,
			{
				ID:           "kr2",
				ShardID:      "sh1",
				Distribution: "ds1",
				LowerBound:   []any{int64(5)},
				ColumnTypes:  []string{qdb.ColumnTypeInteger},
				IsLocked:     false,
				Version:      1,
			},
		}
		is.Equal([]bool{false, false}, []bool{actual[0].IsLocked, actual[0].IsLocked})
		actual[0].IsLocked = false
		actual[1].IsLocked = false
		is.Equal(expected, []kr.KeyRange{*actual[0], *actual[1]})
	})
}

type slowUnlockQDB struct {
	*qdb.MemQDB
	onRead func() error
}

func (q *slowUnlockQDB) LockKeyRangeOps(context.Context, string) (*qdb.KeyRange, error) {
	return &qdb.KeyRange{Locked: true}, nil
}

func (q *slowUnlockQDB) GetDistribution(context.Context, string) (*qdb.Distribution, error) {
	return &qdb.Distribution{}, q.onRead()
}

func (q *slowUnlockQDB) UnlockKeyRangeOps(ctx context.Context, _ string) error {
	select {
	case <-time.After(time.Minute):
	case <-ctx.Done():
	}
	return ctx.Err()
}

func TestSplitUnlock(t *testing.T) {
	for _, readErr := range []error{nil, assert.AnError} {
		for leaves, took := range map[bool]time.Duration{false: time.Minute, true: 2 * qdb.KeyRangeOpLockLeaseTTL * time.Second} {
			t.Run(fmt.Sprintf("read error %v, caller leaves %v", readErr, leaves), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					memqdb, err := prepareDB(ctx)
					assert.NoError(t, err)
					lc := NewCoordinator(&slowUnlockQDB{MemQDB: memqdb, onRead: func() error {
						if leaves {
							cancel()
						}
						return readErr
					}}, nil, qdb.DefaultMaxTxnSize)

					start := time.Now()
					assert.Error(t, lc.Split(ctx, &kr.SplitKeyRange{SourceID: "kr1", KeyRangeID: "kr2"}))
					assert.Equal(t, took, time.Since(start))
				})
			})
		}
	}
}

type failCreateQDB struct {
	*qdb.MemQDB
}

func (q *failCreateQDB) CreateKeyRange(context.Context, *qdb.KeyRange) ([]qdb.QdbStatement, error) {
	return nil, spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "create failed")
}

func TestSplitKeepsErrorCode(t *testing.T) {
	for _, left := range []bool{false, true} {
		t.Run(fmt.Sprintf("split left %v", left), func(t *testing.T) {
			is := assert.New(t)
			ctx := t.Context()
			memqdb, err := prepareDB(ctx)
			is.NoError(err)
			lc := NewCoordinator(memqdb, nil, qdb.DefaultMaxTxnSize)
			is.NoError(lc.CreateKeyRange(ctx, &kr.KeyRange{
				ID:           "kr1",
				ShardID:      "sh1",
				Distribution: "ds1",
				LowerBound:   []any{int64(1)},
				ColumnTypes:  []string{qdb.ColumnTypeInteger},
			}))

			buf := make([]byte, binary.MaxVarintLen64)
			binary.PutVarint(buf, int64(5))
			lc = NewCoordinator(&failCreateQDB{MemQDB: memqdb}, nil, qdb.DefaultMaxTxnSize)
			err = lc.Split(ctx, &kr.SplitKeyRange{
				Bound:      [][]byte{buf},
				SourceID:   "kr1",
				KeyRangeID: "kr2",
				SplitLeft:  left,
			})

			var spqrErr *spqrerror.SpqrError
			if is.ErrorAs(err, &spqrErr) {
				is.Equal(spqrerror.SPQR_KEYRANGE_ERROR, spqrErr.ErrorCode)
			}
		})
	}
}

func TestAlterOptions(t *testing.T) {
	is := assert.New(t)
	ctx := context.Background()
	memqdb, err := prepareDB(ctx)
	is.NoError(err)
	mngr := NewLocalInstanceMetadataMgr(memqdb,
		nil,
		nil,
		topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)

	err = mngr.SetShardOptions(ctx, "sh1", []topology.GenericOption{
		{Name: "host", Arg: "localhost:6432"},
		{Name: "password", Arg: "password"},
		{Name: "user", Arg: "user1"},
		{Name: "host", Arg: "another_host:6432"},
		{Name: "password", Arg: "changed_password"},
	})
	is.NoError(err)
	err = mngr.AlterShardOptions(ctx, "sh1", []topology.GenericOption{
		{Name: "host", Arg: "another_host:6432", Action: topology.GenericOptionActionDrop},
		{Name: "user", Arg: "regress", Action: topology.GenericOptionActionSet},
		{Name: "dbname", Arg: "regress", Action: topology.GenericOptionActionAdd},
		{Name: "sslmode", Arg: "require"},
		{Name: "password", Action: topology.GenericOptionActionDrop},
	})
	is.NoError(err)

	shard, err := mngr.GetShard(ctx, "sh1")
	is.NoError(err)
	is.Equal([]topology.GenericOption{
		{Name: "host", Arg: "localhost:6432"},
		{Name: "user", Arg: "regress"},
		{Name: "dbname", Arg: "regress"},
		{Name: "sslmode", Arg: "require"},
	}, shard.Options())
}
