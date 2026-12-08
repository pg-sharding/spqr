package pool_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/config"
	mockinst "github.com/pg-sharding/spqr/pkg/mock/conn"
	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/pool"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

// TestShardPoolConnectionAcquirePut tests the acquisition and putting of connections in the ShardPool.
// It verifies that the ShardPool correctly acquires a connection and puts it back after use.
func TestShardPoolConnectionAcquirePut(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	ins := mockinst.NewMockDBInstance(ctrl)
	ins.EXPECT().Hostname().AnyTimes().Return("h1")

	shardconn := mockshard.NewMockShardHostInstance(ctrl)
	shardconn.EXPECT().Instance().AnyTimes().Return(ins)
	shardconn.EXPECT().ID().AnyTimes().Return(uint(1234))
	shardconn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)
	shardconn.EXPECT().IsStale().AnyTimes().Return(false)

	shp := pool.NewShardHostPool(func(_ kr.ShardKey, _ config.Host, _ *config.BackendRule) (shard.ShardHostInstance, error) {
		return shardconn, nil
	}, config.Host{Address: "h1"}, &config.BackendRule{
		ConnectionLimit: 1,
	})

	statistics := shp.View()

	assert.Equal(int64(1), statistics.QueueResidualSize)
	assert.Equal(int64(0), statistics.IdleConnections)

	conn, err := shp.Connection(10, kr.ShardKey{
		Name: "sh1",
	})

	assert.NoError(err)
	assert.Equal(shardconn, conn)

	statistics = shp.View()
	assert.Equal(int64(0), statistics.IdleConnections)
	assert.Equal(int64(0), statistics.QueueResidualSize)

	assert.NoError(shp.Put(shardconn))

	statistics = shp.View()
	assert.Equal(int64(1), statistics.QueueResidualSize)
	assert.Equal(int64(1), statistics.IdleConnections)
}

// TestShardPoolConnectionAcquireDiscard tests the acquisition and discarding of connections in the ShardPool.
// It verifies that the ShardPool correctly acquires and discards connections, and updates the connection counts accordingly.
// This test uses a mock DBInstance and a mock Shard for testing purposes.
func TestShardPoolConnectionAcquireDiscard(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	ins := mockinst.NewMockDBInstance(ctrl)
	ins.EXPECT().Hostname().AnyTimes().Return("h1")
	ins.EXPECT().ShardName().AnyTimes().Return("sh1")

	shardconn := mockshard.NewMockShardHostInstance(ctrl)
	shardconn.EXPECT().Instance().AnyTimes().Return(ins)
	shardconn.EXPECT().ID().AnyTimes().Return(uint(1234))
	shardconn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)
	shardconn.EXPECT().IsStale().AnyTimes().Return(false)
	shardconn.EXPECT().Sync().AnyTimes().Return(int64(0))

	shardconn.EXPECT().Close().Times(1)

	shp := pool.NewShardHostPool(func(_ kr.ShardKey, _ config.Host, _ *config.BackendRule) (shard.ShardHostInstance, error) {
		return shardconn, nil
	}, config.Host{Address: "h1"}, &config.BackendRule{
		ConnectionLimit: 1,
	})

	statistics := shp.View()

	assert.Equal(int64(1), statistics.QueueResidualSize)
	assert.Equal(int64(0), statistics.IdleConnections)

	conn, err := shp.Connection(10, kr.ShardKey{
		Name: "sh1",
	})

	assert.NoError(err)
	assert.Equal(shardconn, conn)

	statistics = shp.View()
	assert.Equal(int64(0), statistics.IdleConnections)
	assert.Equal(int64(0), statistics.QueueResidualSize)

	assert.NoError(shp.Discard(shardconn))

	statistics = shp.View()
	assert.Equal(int64(1), statistics.QueueResidualSize)
	assert.Equal(int64(0), statistics.IdleConnections)
}

// TestShardPoolAllocFnError tests the behavior of the ShardPool when the allocation function returns an error.
// It verifies that the ShardPool correctly handles the error and updates its internal state accordingly.
func TestShardPoolAllocFnError(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	ins := mockinst.NewMockDBInstance(ctrl)
	ins.EXPECT().Hostname().AnyTimes().Return("h1")

	shp := pool.NewShardHostPool(func(_ kr.ShardKey, _ config.Host, _ *config.BackendRule) (shard.ShardHostInstance, error) {
		return nil, errors.New("bad")
	}, config.Host{Address: "h1"}, &config.BackendRule{
		ConnectionLimit: 1,
	})

	statistics := shp.View()

	assert.Equal(int64(1), statistics.QueueResidualSize)
	assert.Equal(int64(0), statistics.IdleConnections)

	conn, err := shp.Connection(10, kr.ShardKey{
		Name: "sh1",
	})

	assert.Error(err)
	assert.Nil(conn)

	statistics = shp.View()

	assert.Equal(int64(0), statistics.IdleConnections)
	assert.Equal(int64(1), statistics.QueueResidualSize)
}

func TestShardSwitchTSA(t *testing.T) {

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	ins := mockinst.NewMockDBInstance(ctrl)
	ins.EXPECT().Hostname().AnyTimes().Return("h1")

	beRuleUsr1 := &config.BackendRule{Usr: "usr1", ConnectionLimit: 10}
	beRuleUsr2 := &config.BackendRule{Usr: "usr2", ConnectionLimit: 10}

	usr1Shardconn := mockshard.NewMockShardHostInstance(ctrl)
	usr1Shardconn.EXPECT().Instance().AnyTimes().Return(ins)
	usr1Shardconn.EXPECT().ID().AnyTimes().Return(uint(1234))
	usr1Shardconn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)
	usr1Shardconn.EXPECT().IsStale().AnyTimes().Return(false)
	usr1Shardconn.EXPECT().Usr().AnyTimes().Return("usr1")
	usr1Shardconn.EXPECT().BeRule().AnyTimes().Return(beRuleUsr1)

	usr2Shardconn := mockshard.NewMockShardHostInstance(ctrl)
	usr2Shardconn.EXPECT().Instance().AnyTimes().Return(ins)
	usr2Shardconn.EXPECT().ID().AnyTimes().Return(uint(1234))
	usr2Shardconn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)
	usr2Shardconn.EXPECT().IsStale().AnyTimes().Return(false)
	usr2Shardconn.EXPECT().Usr().AnyTimes().Return("usr2")
	usr1Shardconn.EXPECT().BeRule().AnyTimes().Return(beRuleUsr2)

	cPool := pool.NewPool(func(_ kr.ShardKey, _ config.Host, be *config.BackendRule) (shard.ShardHostInstance, error) {
		switch be.Usr {
		case "usr1":
			return usr1Shardconn, nil
		case "usr2":
			return usr2Shardconn, nil
		default:
			return nil, fmt.Errorf("unknown user")
		}
	})

	cPool.SetRule(beRuleUsr1)

	conn, err := cPool.ConnectionHost(0, kr.ShardKey{Name: "sh1"}, config.Host{Address: "h1"})
	assert.NoError(err)
	assert.Equal("usr1", conn.Usr())

	assert.NoError(cPool.Put(conn))

	cPool.SetRule(beRuleUsr2)

	conn, err = cPool.ConnectionHost(0, kr.ShardKey{Name: "sh1"}, config.Host{Address: "h1"})
	assert.NoError(err)
	assert.Equal("usr2", conn.Usr())
}

func runnerPool(t *testing.T, connLimit, clientCount int) {
	t.Helper()

	assert := assert.New(t)
	ctrl := gomock.NewController(t)

	conns := make([]shard.ShardHostInstance, 0, connLimit)

	for i := range connLimit {
		shardconn := mockshard.NewMockShardHostInstance(ctrl)

		ins := mockinst.NewMockDBInstance(ctrl)
		ins.EXPECT().Hostname().AnyTimes().Return(fmt.Sprintf("h%d", i))
		shardconn.EXPECT().InstanceHostname().AnyTimes().Return(fmt.Sprintf("h%d", i))

		shardconn.EXPECT().Instance().AnyTimes().Return(ins)
		shardconn.EXPECT().ID().AnyTimes().Return(uint(1234*100 + i))
		shardconn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)
		shardconn.EXPECT().IsStale().AnyTimes().Return(false)

		conns = append(conns, shardconn)
	}

	afterBootstrap := false
	it := 0
	shkey := kr.ShardKey{
		Name: "1",
	}

	shp := pool.NewShardHostPool(func(_ kr.ShardKey, _ config.Host, _ *config.BackendRule) (shard.ShardHostInstance, error) {
		if afterBootstrap {

			assert.Fail("connection pool overflow")

			return nil, errors.New("bad")
		}

		return conns[it], nil
	}, config.Host{Address: "h1"}, &config.BackendRule{
		ConnectionLimit: connLimit,
		DisableJitter:   true,
	})

	for it = 0; it < connLimit; it++ {
		_, err := shp.Connection(uint(it+1), shkey)
		assert.NoError(err)
	}

	for it = range connLimit {
		assert.NoError(shp.Put(conns[it]))
	}

	afterBootstrap = true

	var wg sync.WaitGroup

	var cntExec atomic.Uint64

	wg.Add(clientCount)

	for range clientCount {
		go func() {
			defer wg.Done()

			for range 100 {
				conn, err := shp.Connection(1, shkey)

				assert.NoError(err)

				assert.NotNil(conn)

				cntExec.Add(1)

				assert.NoError(shp.Put(conn))
			}
		}()
	}

	wg.Wait()

	assert.Equal(cntExec.Load(), uint64(clientCount*100))
}

// TestShardPoolConnectionAcquireLimit tests the connection acquisition limit of the ShardPool.
// It creates a pool of shard connections and simulates multiple goroutines trying to acquire and release connections.
// The test ensures that the connection acquisition limit is respected and that connections are properly released.
// It uses the assert package for assertions and the gomock package for creating mock objects.
// The test expects the connection limit to be set to 10 and checks that at least 15% of the connection acquisition attempts are successful.
func TestShardPoolConnectionAcquireLimit(t *testing.T) {

	for _, tt := range []struct {
		connLimit int
		clients   int
	}{
		{
			connLimit: 1,
			clients:   2,
		},
		{
			connLimit: 10,
			clients:   30,
		},

		{
			connLimit: 100,
			clients:   300,
		},
	} {
		runnerPool(t, tt.connLimit, tt.clients)
	}
}

func TestShardPoolConnectionWaitCanBeCanceled(t *testing.T) {
	ctrl := gomock.NewController(t)
	assert := assert.New(t)

	instance := mockinst.NewMockDBInstance(ctrl)
	instance.EXPECT().Hostname().AnyTimes().Return("h1")

	shardConn := mockshard.NewMockShardHostInstance(ctrl)
	shardConn.EXPECT().Instance().AnyTimes().Return(instance)
	shardConn.EXPECT().ID().AnyTimes().Return(uint(1234))
	shardConn.EXPECT().TxStatus().AnyTimes().Return(txstatus.TXIDLE)

	var allocations atomic.Int64
	shp := pool.NewShardHostPool(func(_ kr.ShardKey, _ config.Host, _ *config.BackendRule) (shard.ShardHostInstance, error) {
		allocations.Add(1)
		return shardConn, nil
	}, config.Host{Address: "h1"}, &config.BackendRule{ConnectionLimit: 1})

	connection, err := shp.Connection(1, kr.ShardKey{Name: "sh1"})
	assert.NoError(err)

	contextualPool, ok := shp.(interface {
		ConnectionContext(context.Context, uint, kr.ShardKey) (shard.ShardHostInstance, error)
	})
	assert.True(ok)

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := contextualPool.ConnectionContext(ctx, 2, kr.ShardKey{Name: "sh1"})
		result <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-result:
		assert.ErrorIs(err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("connection acquisition did not stop after context cancellation")
	}

	assert.Equal(int64(1), allocations.Load())
	assert.NoError(shp.Put(connection))
	assert.Equal(int64(1), shp.View().QueueResidualSize)
}
