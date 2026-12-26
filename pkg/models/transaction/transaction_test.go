package transaction

import (
	"testing"

	"github.com/google/uuid"
	proto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/stretchr/testify/assert"
)

func TestTransactionFromProto(t *testing.T) {
	is := assert.New(t)
	t.Run("happy path", func(_ *testing.T) {
		seqName := "something"
		protoTran := &proto.MetaTransactionReply{
			TransactionId: "6ca41a0b-8446-4098-abcf-d9802bea3447",
			MetaCmdList: []*proto.MetaTransactionGossipCommand{
				{
					CreateSequence: &proto.CreateSequenceGossip{
						SeqName: seqName,
					},
				},
			},
		}
		transactionId, err := uuid.Parse("6ca41a0b-8446-4098-abcf-d9802bea3447")
		is.NoError(err)
		chunk := NewMetaTransactionChunk([]*proto.MetaTransactionGossipCommand{
			{
				CreateSequence: &proto.CreateSequenceGossip{
					SeqName: seqName,
				},
			},
		},
		)
		is.NoError(err)
		expected := MetaTransaction{
			TransactionId: transactionId,
			Operations:    chunk,
		}

		actual, err := TransactionFromProto(protoTran)
		is.NoError(err)
		is.Equal(expected, *actual)
	})

}

func TestCheckCommandPart(t *testing.T) {
	t.Run("pass through ERROR", func(t *testing.T) {
		is := assert.New(t)
		actual := checkCommandPart(nil, GRError, GRCreateSequence)
		is.Equal(actual, GRError)
		data := &proto.CreateSequenceGossip{}
		actual = checkCommandPart(data, GRError, GRUnknown)
		is.Equal(actual, GRError)
		var data1 *proto.CreateSequenceGossip
		actual = checkCommandPart(data1, GRError, GRCreateSequence)
		is.Equal(actual, GRError)
	})
	t.Run("nil passed no changes", func(t *testing.T) {
		is := assert.New(t)
		actual := checkCommandPart(nil, GRCreateSequence, GRCreateSequence)
		is.Equal(actual, GRCreateSequence)
		actual = checkCommandPart(nil, GRUnknown, GRUnknown)
		is.Equal(actual, GRUnknown)
	})
	t.Run("empty data passed no changes", func(t *testing.T) {
		is := assert.New(t)
		var data *proto.CreateSequenceGossip
		actual := checkCommandPart(data, GRCreateSequence, GRCreateSequence)
		is.Equal(actual, GRCreateSequence)
		actual = checkCommandPart(data, GRUnknown, GRUnknown)
		is.Equal(actual, GRUnknown)
	})
	t.Run("NO EMPTY data passed GRUnknown current", func(t *testing.T) {
		is := assert.New(t)
		data := &proto.CreateSequenceGossip{}
		actual := checkCommandPart(data, GRUnknown, GRCreateSequence)
		is.Equal(actual, GRCreateSequence)
	})
	t.Run("NO EMPTY data passed current IS NOT GRUnknown", func(t *testing.T) {
		is := assert.New(t)
		data := &proto.CreateSequenceGossip{}
		actual := checkCommandPart(data, GRDropKeyRange, GRCreateSequence)
		is.Equal(actual, GRError)
	})
}

func TestGetGossipRequestType(t *testing.T) {
	is := assert.New(t)
	t.Run("happy path proto.CreateDistributionGossip", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.True(ok)
		is.Equal(GRCreateSequence, actual)
	})
	t.Run("happy path proto.CreateDistributionGossip", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.True(ok)
		is.Equal(GRCreateSequence, actual)
	})

	t.Run("failed algebraic type parsing", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			DropKeyRange:   &proto.DropKeyRangeGossip{},
			CreateSequence: &proto.CreateSequenceGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.False(ok)
		is.Equal(GRError, actual)
	})

	t.Run("happy path proto.DropKeyRangeGossip", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			DropKeyRange: &proto.DropKeyRangeGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.True(ok)
		is.Equal(GRDropKeyRange, actual)
	})
	t.Run("failed algebraic type parsing, case 2", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
			DropKeyRange:   &proto.DropKeyRangeGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.False(ok)
		is.Equal(GRError, actual)
	})
	t.Run("failed algebraic type parsing, case 2", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{}
		actual, ok := GetGossipRequestType(cmd)
		is.False(ok)
		is.Equal(GRUnknown, actual)
	})
	t.Run("failed algebraic type parsing, case: NOT NILL, NIL, NOT NILL", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
			DropKeyRange:   &proto.DropKeyRangeGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.False(ok)
		is.Equal(GRError, actual)
	})

	t.Run("happy path proto.CreateSequenceGossip", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.True(ok)
		is.Equal(GRCreateSequence, actual)
	})
	t.Run("fail proto.CreateSequenceGossip", func(_ *testing.T) {
		cmd := &proto.MetaTransactionGossipCommand{
			CreateSequence: &proto.CreateSequenceGossip{},
			DropKeyRange:   &proto.DropKeyRangeGossip{},
		}
		actual, ok := GetGossipRequestType(cmd)
		is.False(ok)
		is.Equal(GRError, actual)
	})
}
