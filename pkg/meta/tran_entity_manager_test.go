package meta_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	mtran "github.com/pg-sharding/spqr/pkg/models/transaction"
	proto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/stretchr/testify/assert"

	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/meta"
	distributions "github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/qdb"
)

func TestTranEntitySaveBefore(t *testing.T) {
	is := assert.New(t)
	list := meta.NewMetaEntityList[*distributions.Distribution]()
	list.Save("ds1", &distributions.Distribution{Id: "ds1", ColTypes: []string{"integer"}})
	list.Save("ds2", &distributions.Distribution{Id: "ds2", ColTypes: []string{"integer"}})
	expectedExist := map[string]*distributions.Distribution{"ds1": {Id: "ds1", ColTypes: []string{"integer"}}, "ds2": {Id: "ds2", ColTypes: []string{"integer"}}}
	expectedDeleted := map[string]struct{}{}
	is.Equal(expectedExist, list.Items())
	is.Equal(expectedDeleted, list.DeletedItems())

	list.Delete("ds1")
	expectedExist = map[string]*distributions.Distribution{"ds2": {Id: "ds2", ColTypes: []string{"integer"}}}
	expectedDeleted = map[string]struct{}{"ds1": {}}
	is.Equal(expectedExist, list.Items())
	is.Equal(expectedDeleted, list.DeletedItems())
}
func TestTranEntityDelBefore(t *testing.T) {
	is := assert.New(t)
	list := meta.NewMetaEntityList[*distributions.Distribution]()
	list.Delete("ds1")
	list.Delete("ds3")
	expectedExist := map[string]*distributions.Distribution{}
	expectedDeleted := map[string]struct{}{"ds1": {}, "ds3": {}}
	is.Equal(expectedExist, list.Items())
	is.Equal(expectedDeleted, list.DeletedItems())

	list.Save("ds3", &distributions.Distribution{Id: "ds3", ColTypes: []string{"integer"}})
	expectedExist = map[string]*distributions.Distribution{"ds3": {Id: "ds3", ColTypes: []string{"integer"}}}
	expectedDeleted = map[string]struct{}{"ds1": {}}
	is.Equal(expectedExist, list.Items())
	is.Equal(expectedDeleted, list.DeletedItems())
}

func TestTranGetKeyRange(t *testing.T) {
	is := assert.New(t)
	now := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := qdb.WithKeyRangeWriteTime(context.Background(), now)

	t.Run("test drop key range", func(_ *testing.T) {
		memqdb, err := prepareDbTestValidate(ctx)
		is.NoError(err)
		mngr := coord.NewLocalInstanceMetadataMgr(memqdb, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
		var kr1 = &kr.KeyRange{
			ID:           "kr1",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(0)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     true,
		}
		err = mngr.CreateKeyRange(ctx, kr1)
		is.NoError(err)

		tranMngr := meta.NewTranEntityManager(mngr)

		var kr2 = &kr.KeyRange{
			ID:           "kr2",
			ShardID:      "sh1",
			Distribution: "ds1",
			LowerBound:   []any{int64(10)},
			ColumnTypes:  []string{qdb.ColumnTypeInteger},
			IsLocked:     true,
		}
		err = meta.ValidateKeyRangeForCreate(ctx, tranMngr, kr2)
		is.NoError(err)
		err = tranMngr.CreateKeyRange(ctx, kr2)
		is.NoError(err)
		//NO COMMIT QDB!!!

		kr1.Version = 1
		kr1.CreatedAt, kr1.UpdatedAt = &now, &now
		kr2.Version = 1
		kr2.CreatedAt, kr2.UpdatedAt = &now, &now
		//drop all kr one by one
		actualList, err := tranMngr.ListKeyRanges(ctx, "ds1")
		is.NoError(err)
		is.Equal([]*kr.KeyRange{kr1, kr2}, actualList)
		err = tranMngr.DropKeyRange(ctx, "kr2")
		is.NoError(err)
		actualList, err = tranMngr.ListKeyRanges(ctx, "ds1")
		is.NoError(err)
		is.Equal([]*kr.KeyRange{kr1}, actualList)

		err = tranMngr.DropKeyRange(ctx, "kr1")
		is.NoError(err)
		actualList, err = tranMngr.ListKeyRanges(ctx, "ds1")
		is.NoError(err)
		is.Equal([]*kr.KeyRange{}, actualList)

	})

}

func TestTranState(t *testing.T) {
	t.Run("setTransaction happy path", func(_ *testing.T) {
		is := assert.New(t)
		seqName := "something"
		transactionId1, err := uuid.Parse("6ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		chunk := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: seqName,
				},
			},
		},
		)
		is.NoError(err)
		tran1 := mtran.MetaTransaction{
			TransactionId: transactionId1,
			Operations:    chunk,
		}

		state := meta.NewTransactionState()
		err = state.SetTransaction(&tran1)
		is.NoError(err)
	})
	t.Run("setTransaction tran over tran fails", func(_ *testing.T) {
		is := assert.New(t)
		transactionId1, err := uuid.Parse("6ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		transactionId2, err := uuid.Parse("7ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		chunk := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
		},
		)
		is.NoError(err)
		tran1 := mtran.MetaTransaction{
			TransactionId: transactionId1,
			Operations:    chunk,
		}
		tran2 := mtran.MetaTransaction{
			TransactionId: transactionId2,
			Operations:    chunk,
		}

		state := meta.NewTransactionState()
		err = state.SetTransaction(&tran1)
		is.NoError(err)
		err = state.SetTransaction(&tran2)
		is.EqualError(err, "corrupted transaction state (setTransaction)")
	})
	t.Run("setTransaction tran over chunk fails", func(_ *testing.T) {
		is := assert.New(t)
		transactionId2, err := uuid.Parse("7ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		chunk := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
		},
		)
		is.NoError(err)
		tran2 := mtran.MetaTransaction{
			TransactionId: transactionId2,
			Operations:    chunk,
		}

		state := meta.NewTransactionState()
		err = state.Append([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
		})
		is.NoError(err)
		err = state.SetTransaction(&tran2)
		is.EqualError(err, "transaction state begins with no transaction flow")
	})
	t.Run("append chunk for tran success", func(_ *testing.T) {
		is := assert.New(t)
		transactionId2, err := uuid.Parse("7ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		chunk := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
		},
		)
		is.NoError(err)
		tran2 := mtran.MetaTransaction{
			TransactionId: transactionId2,
			Operations:    chunk,
		}

		state := meta.NewTransactionState()

		err = state.SetTransaction(&tran2)
		is.NoError(err)

		err = state.Append([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq2",
				},
			},
		})

		is.NoError(err)
	})

	t.Run("append chunk for chunk success", func(_ *testing.T) {
		is := assert.New(t)

		chunk1 := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
		},
		)
		chunk2 := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq2",
				},
			},
		},
		)

		state := meta.NewTransactionState()

		err := state.Append(chunk1.GossipRequests)
		is.NoError(err)
		err = state.Append(chunk2.GossipRequests)
		is.NoError(err)
		expected := mtran.NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq1",
				},
			},
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: "seq2",
				},
			},
		},
		)
		is.Equal(state.Chunk, expected)
	})

	t.Run("test double execute chunk fails", func(_ *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		assert.NoError(t, err)
		mngr := coord.NewLocalInstanceMetadataMgr(memqdb, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
		tranMngr := meta.NewTranEntityManager(mngr)
		is.NoError(mngr.CreateKeyRange(ctx, kr1))

		err = tranMngr.DropKeyRange(ctx, kr1.ID)
		is.NoError(err)
		err = tranMngr.ExecNoTran(ctx)
		is.NoError(err)
		err = tranMngr.ExecNoTran(ctx)
		is.EqualError(err, "can't double execute chunk")
	})
	t.Run("test double commit transaction fails", func(_ *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		assert.NoError(t, err)
		mngr := coord.NewLocalInstanceMetadataMgr(memqdb, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
		is.NoError(mngr.CreateKeyRange(ctx, kr1))
		tranMngr := meta.NewTranEntityManager(mngr)
		err = tranMngr.BeginTran(ctx)
		is.NoError(err)
		err = tranMngr.DropKeyRange(ctx, kr1.ID)
		is.NoError(err)
		err = tranMngr.CommitTran(ctx)
		is.NoError(err)
		err = tranMngr.CommitTran(ctx)
		is.EqualError(err, "can't double transaction")
	})
}

func TestTranListSequences(t *testing.T) {
	t.Run("test with save changes", func(_ *testing.T) {
		is := assert.New(t)
		ctx := context.Background()
		memqdb, err := prepareDB(ctx)
		assert.NoError(t, err)
		mngr := coord.NewLocalInstanceMetadataMgr(memqdb, nil, nil, topology.TopMgrFromMap(map[string]*topology.DataShard{}), false, nil, qdb.DefaultMaxTxnSize)
		statements, err := memqdb.CreateSequence(ctx, "test1", 1)
		is.NoError(err)
		is.NoError(memqdb.ExecNoTransaction(ctx, statements))

		tranMngr := meta.NewTranEntityManager(mngr)
		err = tranMngr.CreateSequence(ctx, "test2", 2)
		is.NoError(err)
		//NO COMMIT QDB!!!
		err = tranMngr.CreateSequence(ctx, "test2", 2)
		is.Error(err)
		//NO COMMIT QDB!!!

		//check List
		actualList, err := tranMngr.ListSequences(ctx)
		is.NoError(err)
		is.Len(actualList, 2)
		is.Equal([]string{"test2", "test1"}, actualList)
	})
}
