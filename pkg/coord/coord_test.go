package coord

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/meta"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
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
		tranMngr := meta.NewTranEntityManager(mngr)

		ds1 := distributions.NewDistribution("ds1", []string{"integer"})
		var kr1 = &kr.KeyRange{
			ID:           "kr1",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(1)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     false,
		}
		err = tranMngr.CreateKeyRange(ctx, kr1, ds1.ColTypes)
		is.NoError(err)
		err = tranMngr.ExecNoTran(ctx)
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
		tranMngr := meta.NewTranEntityManager(mngr)

		var kr1 = &kr.KeyRange{
			ID:           "kr1",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(1)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     false,
			Version:      1,
		}
		err = tranMngr.CreateKeyRange(ctx, kr1, []string{qdb.ColumnTypeInteger})
		is.NoError(err)
		err = tranMngr.ExecNoTran(ctx)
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
	t.Run("split fail shard metadata update", func(t *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		is.NoError(err)
		buf := make([]byte, binary.MaxVarintLen64)
		binary.PutVarint(buf, int64(1))
		stmts, err := memqdb.CreateKeyRange(ctx, &qdb.KeyRange{KeyRangeID: "kr1", ShardID: "sh1", DistributionId: "ds1", LowerBound: [][]byte{buf}})
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, stmts))
		mngr := NewLocalInstanceMetadataMgr(memqdb, nil, nil, nil, false, nil, qdb.DefaultMaxTxnSize)

		cfg := config.CoordinatorConfig()
		prev := *cfg
		defer func() { *cfg = prev }()
		cfg.UseSPQRGuard = true
		cfg.ShardDataCfg = filepath.Join(t.TempDir(), "shard_data.yaml")
		is.NoError(os.WriteFile(cfg.ShardDataCfg, []byte("shards: {}\n"), 0o600))

		bound := make([]byte, binary.MaxVarintLen64)
		binary.PutVarint(bound, int64(5))
		for range 2 {
			err = mngr.Split(ctx, &kr.SplitKeyRange{Bound: [][]byte{bound}, SourceID: "kr1", KeyRangeID: "kr2"})
			is.ErrorContains(err, "shard \"sh1\" does not exist in shard data config")
			krs, err := mngr.ListAllKeyRanges(ctx)
			is.NoError(err)
			is.Len(krs, 1)
		}
	})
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
