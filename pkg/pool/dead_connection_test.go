//go:build linux

package pool

import (
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/config"
	mockinst "github.com/pg-sharding/spqr/pkg/mock/conn"
	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/tsa"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

type checkoutFixture struct {
	ShardHostsPool
	queue     []shard.ShardHostInstance
	closeErr  error
	discarded int
	acquired  int
}

func (f *checkoutFixture) ConnectionHost(_ uint, _ kr.ShardKey, _ config.Host) (shard.ShardHostInstance, error) {
	s := f.queue[f.acquired]
	f.acquired++
	if s == nil {
		return nil, net.ErrClosed
	}
	return s, nil
}

func (f *checkoutFixture) Discard(_ shard.ShardHostInstance) error {
	f.discarded++
	return f.closeErr
}

func TestDeadTLSCheckoutReacquiresBeforeCallback(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })
	tcp, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { assert.NoError(t, tcp.Close()) })
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { assert.NoError(t, peer.Close()) })
	closed, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	other, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { assert.NoError(t, other.Close()) })
	if err = closed.Close(); err != nil {
		t.Fatal(err)
	}

	ctrl := gomock.NewController(t)
	makeShard := func(c net.Conn) *mockshard.MockShardHostInstance {
		i := mockinst.NewMockDBInstance(ctrl)
		i.EXPECT().Conn().Return(tls.Client(c, &tls.Config{ServerName: "fixture"})).AnyTimes()
		s := mockshard.NewMockShardHostInstance(ctrl)
		s.EXPECT().Instance().Return(i).AnyTimes()
		return s
	}
	dead, fresh, alive := makeShard(closed), makeShard(closed), makeShard(tcp)
	dead.EXPECT().CreatedAt().Return(time.Now().Add(-time.Minute)).AnyTimes()
	fresh.EXPECT().CreatedAt().DoAndReturn(time.Now).AnyTimes()

	for _, tt := range []struct {
		name      string
		queue     []shard.ShardHostInstance
		closeErr  error
		discarded int
		wantCalls int
	}{
		{"dead idle sockets", []shard.ShardHostInstance{dead, dead, dead, alive}, nil, 3, 1},
		{"close failed", []shard.ShardHostInstance{dead, alive}, net.ErrClosed, 1, 1},
		{"new sockets fail", []shard.ShardHostInstance{fresh, fresh, fresh}, nil, 3, 0},
		{"dial errors", []shard.ShardHostInstance{nil, dead, nil, nil}, nil, 1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := &checkoutFixture{queue: tt.queue, closeErr: tt.closeErr}
			p := &DBPool{pool: f, cache: NewDbpoolCache(), recheckTCP: true, AcquireRetryCount: DefaultAcquireRetryCount}
			calls := 0
			check := func(s shard.ShardHostInstance) bool {
				calls++
				assert.Same(t, alive, s)
				return true
			}
			got := p.traverseHostsMatchCB(ConnAllocParams{Clid: 1, Tsa: tsa.TSA("read-only")},
				kr.ShardKey{Name: "primary"}, []config.Host{{Address: "primary:5432"}}, map[string]string{}, check)
			assert.Equal(t, len(tt.queue), f.acquired)
			assert.Equal(t, tt.discarded, f.discarded)
			assert.Equal(t, tt.wantCalls, calls)
			if tt.wantCalls == 0 {
				assert.Nil(t, got)
			} else {
				assert.Same(t, alive, got)
			}
		})
	}
}
