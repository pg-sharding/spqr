package server

import (
	"testing"

	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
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

func TestShardUnavailable(t *testing.T) {
	srv := NewShardServer(nil)
	_, receiveErr := srv.ReceiveShard(1)

	for _, tt := range []struct {
		operation string
		err       error
	}{
		{"reset shard connection", srv.Reset()},
		{"send to shard", srv.Send(nil)},
		{`send to shard "sh1"`, srv.SendShard(nil, kr.ShardKey{Name: "sh1"})},
		{"receive from shard", receiveErr},
		{"clean up shard connection", srv.Cleanup(nil)},
		{"clean up shard connection (missing host)", srv.cleanupLockFree(nil, nil)},
		{"cancel shard query", srv.Cancel()},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			assert.ErrorIs(t, tt.err, ErrShardUnavailable)
			assert.EqualError(t, tt.err, tt.operation+": shard is unavailable, try again later")
		})
	}
}
