package server

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	mockpool "github.com/pg-sharding/spqr/pkg/mock/pool"
	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/pool"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

func TestName_NilShard(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	srv := NewShardServer(nil)

	assert.Equal(t, "", srv.Name())
}

func TestDataPending_NilShard(t *testing.T) {
	srv := NewShardServer(nil)

	assert.False(t, srv.DataPending())
}

func TestName_WithShard(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSh := mockshard.NewMockShardHostInstance(ctrl)
	mockSh.EXPECT().Name().Return("sh1")

	srv := NewShardServer(nil)
	var sh shard.ShardHostInstance = mockSh
	srv.shard.Store(&sh)

	assert.Equal(t, "sh1", srv.Name())
}

func TestDataPendingAfterShardErrorAndReset(t *testing.T) {
	ctrl := gomock.NewController(t)
	provider := mockpool.NewMockConnectionProvider(ctrl)
	host := mockshard.NewMockShardHostInstance(ctrl)
	params := pool.ConnAllocParams{}
	key := kr.ShardKey{Name: "sh1"}
	provider.EXPECT().ConnectionWithTSA(params, key).Return(host, nil)
	host.EXPECT().ID().Return(uint(1))
	host.EXPECT().Send(gomock.Any()).Return(errors.New("shard query failed"))
	provider.EXPECT().Put(host).Return(nil)

	srv := NewShardServer(provider)
	assert.NoError(t, srv.AllocateGangMember(params, key))
	assert.Error(t, srv.Send(&pgproto3.Query{String: "SELECT 1"}))
	assert.NoError(t, srv.Reset())
	assert.False(t, srv.DataPending())
}
