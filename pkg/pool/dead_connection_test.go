//go:build linux

package pool

import (
	"crypto/tls"
	"net"
	"testing"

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
	discarded int
	acquired  int
}

func (f *checkoutFixture) ConnectionHost(_ uint, _ kr.ShardKey, _ config.Host) (shard.ShardHostInstance, error) {
	s := f.queue[f.acquired]
	f.acquired++
	return s, nil
}
func (f *checkoutFixture) Discard(_ shard.ShardHostInstance) error { f.discarded++; return nil }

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
	for _, attempts := range []int{1, 2} {
		t.Run(string(rune('0'+attempts)), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			makeShard := func(c net.Conn) *mockshard.MockShardHostInstance {
				i := mockinst.NewMockDBInstance(ctrl)
				i.EXPECT().Conn().Return(c).AnyTimes()
				s := mockshard.NewMockShardHostInstance(ctrl)
				s.EXPECT().Instance().Return(i).AnyTimes()
				return s
			}
			dead := makeShard(tls.Client(closed, &tls.Config{ServerName: "fixture"}))
			alive := makeShard(tls.Client(tcp, &tls.Config{ServerName: "fixture"}))
			f := &checkoutFixture{queue: []shard.ShardHostInstance{dead, alive}}
			p := &DBPool{pool: f, recheckTCP: true, AcquireRetryCount: attempts}
			calls := 0
			got := p.traverseHostsMatchCB(ConnAllocParams{Clid: 1, Tsa: tsa.TSA("read-only")}, kr.ShardKey{Name: "primary"}, []config.Host{{Address: "primary:5432"}}, map[string]string{}, func(s shard.ShardHostInstance) bool {
				calls++
				if s != alive {
					t.Fatal("discarded socket reached callback")
				}
				return true
			})
			if f.discarded != 1 || f.acquired != attempts {
				t.Fatalf("acquired=%d discarded=%d", f.acquired, f.discarded)
			}
			if attempts == 1 && (got != nil || calls != 0) {
				t.Fatal("exhausted checkout returned dead socket")
			}
			if attempts == 2 && (got != alive || calls != 1) {
				t.Fatal("fresh TLS socket rejected")
			}
		})
	}
}
