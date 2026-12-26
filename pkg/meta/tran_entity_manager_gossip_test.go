package meta

import (
	"context"
	"testing"

	proto "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/stretchr/testify/assert"
)

func TestTranDropKeyRange(t *testing.T) {
	is := assert.New(t)
	ctx := context.Background()

	tranMngr := NewTranEntityManager(nil)
	err := tranMngr.DropKeyRange(ctx, "kr2")
	is.NoError(err)
	err = tranMngr.DropKeyRange(ctx, "kr1")
	is.NoError(err)

	//check statements in manager state
	expected := []*proto.MetaTransactionGossipCommand{
		{DropKeyRange: &proto.DropKeyRangeGossip{
			Id: []string{"kr2"},
		},
		},
		{DropKeyRange: &proto.DropKeyRangeGossip{
			Id: []string{"kr1"},
		},
		},
	}
	is.Equal(expected, tranMngr.state.Chunk.GossipRequests)
}
