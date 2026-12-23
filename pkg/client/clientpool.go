package client

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/errcounter"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/netutil"
	spqrlog "github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/rs/zerolog"
)

type ClientInfo interface {
	Client

	RAddr() string
}

type ClientInfoImpl struct {
	Client
	rAddr string
}

func (rci ClientInfoImpl) Logger() *zerolog.Logger {
	return spqrlog.ForClient(rci.Client)
}

// WaitEvent returns the wait event for the underlying client, if available.
func (rci ClientInfoImpl) WaitEvent() (string, string) {
	if provider, ok := rci.Client.(interface{ WaitEvent() (string, string) }); ok {
		return provider.WaitEvent()
	}
	return "", ""
}

// RAddr returns the remote address of the ClientInfoImpl object.
//
// Parameters:
// - None.
//
// Returns:
// - string: A string representing the remote address.
func (rci ClientInfoImpl) RAddr() string {
	return rci.rAddr
}

type Pool interface {
	errcounter.ErrCounter

	ClientPoolForeach(cb func(client ClientInfo) error) error

	Put(client Client) error
	Pop(id uint) (bool, error)

	/* Same as Shutdown(), but does not immediately kill user */
	GracShutdown()
	Shutdown() error
}

type PoolImpl struct {
	pool sync.Map

	// XXX: refactor this logic to some common iface
	// Background health checking
	healthCheckCtx    context.Context
	healthCheckCancel context.CancelFunc
	deadCheckInterval time.Duration

	counters map[string]*atomic.Uint64
}

// ErrorCounts implements [Pool].
func (c *PoolImpl) ErrorCounts() map[string]uint64 {
	rep := map[string]uint64{}
	for k, v := range c.counters {
		rep[k] = v.Load()
	}

	return rep
}

// ReportError implements [Pool].
func (c *PoolImpl) ReportError(errtype string) {
	/* If reported error is of unknown type, ignore */
	if v, ok := c.counters[errtype]; ok {
		v.Add(1)
	}
}

var _ Pool = &PoolImpl{}

// TODO : unit tests

// Put adds a client to the client pool.
//
// It acquires a write lock on the mutex to ensure exclusive access to the pool.
// Then, it adds the provided client to the pool using the client's ID as the key.
// Finally, it releases the lock and returns nil.
//
// Parameters:
//   - client (Client): The client to be added to the pool.
//
// Returns:
//   - error: An error if any occurred during the process.
func (c *PoolImpl) Put(client Client) error {
	c.pool.Store(client.ID(), client)
	client.SetErrCounter(c)
	return nil
}

// TODO : unit tests

// Pop removes a client with the specified ID from the client pool.
//
// It first acquires a write lock on the mutex to ensure exclusive access to the pool.
// Then, it checks if a client with the specified ID exists in the pool.
// If it does, it closes the client, removes it from the pool, and returns true and nil.
// Otherwise, it returns false and nil.
//
// Parameters:
//   - id (uint): The ID of the client to be removed from the pool.
//
// Returns:
//   - ok: A boolean indicating whether the client was successfully removed from the pool.
//   - error: An error if any occurred during the process, including context cancellation or timeout.
func (c *PoolImpl) Pop(id uint) (bool, error) {
	var err error
	cl, ok := c.pool.LoadAndDelete(id)
	if ok {
		_ = cl.(Client).Cancel()
		err = cl.(Client).Close()
	}

	return ok, err
}

// TODO : unit tests

func (c *PoolImpl) GracShutdown() {
	if c.healthCheckCancel != nil {
		c.healthCheckCancel()
	}
}

// Shutdown shuts down the client pool by closing all clients and releasing associated resources.
//
// It iterates over all clients in the pool, closes each client, and then clears the pool.
//
// Parameters:
// - None.
//
// Returns:
//   - error: An error if any occurred during the shutdown process.
func (c *PoolImpl) Shutdown() error {

	c.GracShutdown()

	c.pool.Range(func(_, value any) bool {
		cl, ok := value.(Client)
		if !ok {
			spqrlog.Zero.Error().Msg("unexpected client pool value type")
			return true
		}
		go func(cl Client) {
			if err := cl.Shutdown(); err != nil {
				spqrlog.ForClient(cl).Error().Err(err).Msg("")
			}
		}(cl)

		return true
	})

	return nil
}

// TODO : unit tests

// ClientPoolForeach iterates over all clients in the client pool and executes the provided function for each client.
//
// The provided function should have the following signature:
//
//	func(clientID uint, client Client) error
//
// Parameters:
//   - f (func): The function to be executed for each client.
//
// Returns:
//   - error: An error if any occurred during the iteration.
func (c *PoolImpl) ClientPoolForeach(cb func(client ClientInfo) error) error {

	c.pool.Range(func(_, value any) bool {
		cl, ok := value.(Client)
		if !ok {
			spqrlog.Zero.Error().Msg("unexpected client pool value type")
			return true
		}

		if err := cb(ClientInfoImpl{Client: cl, rAddr: "local"}); err != nil {
			spqrlog.ForClient(cl).Error().Err(err).Msg("")
			return false
		}

		return true
	})

	return nil
}

// StartBackgroundHealthCheck starts background health checking for disconnected clients
func (c *PoolImpl) StartBackgroundHealthCheck() {
	if c.deadCheckInterval <= 0 {
		return // Disabled
	}

	ctx, cancel := context.WithCancel(context.Background())
	c.healthCheckCancel = cancel
	c.healthCheckCtx = ctx

	go c.backgroundHealthCheckLoop()
}

// backgroundHealthCheckLoop runs the background health checking
func (c *PoolImpl) backgroundHealthCheckLoop() {
	spqrlog.Zero.Info().Msg("PoolImpl client background health check started")

	ticker := time.NewTicker(c.deadCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.healthCheckCtx.Done():
			spqrlog.Zero.Info().Msg("PoolImpl client background health check stopped")
			return
		case <-ticker.C:
			_ = c.ClientPoolForeach(func(cl ClientInfo) error {

				if !netutil.TCPCheckAliveness(cl.Conn()) {

					spqrlog.ForClient(cl).Info().Uint("client", cl.ID()).Msg("Found un-alive client")
					if err := cl.Cancel(); err != nil {
						spqrlog.ForClient(cl).Error().Uint("client", cl.ID()).Err(err).Msg("failed to send cancel request to client")
						/* Do not fail, continue with next client */
					}
				}
				return nil
			})
		}
	}
}

const (
	DefaultClientDeadCheckInterval = time.Duration(time.Second * 15)
)

// NewClientPool creates a new instance of the PoolImpl struct, which implements the Pool interface.
//
// It initializes the pool map with an empty map and the mutex with a new sync.Mutex.
// The function returns a pointer to the newly created PoolImpl instance.
//
// Parameters:
// - None.
//
// Returns:
// - Pool: A pointer to the newly created PoolImpl instance.
func NewClientPool(clientDeadCheckInterval time.Duration) Pool {
	pl := &PoolImpl{
		pool:              sync.Map{},
		deadCheckInterval: config.ValueOrDefaultDuration(config.RouterConfig().ClientPoolDeadCheckInterval, clientDeadCheckInterval),
		counters:          map[string]*atomic.Uint64{},
	}

	for k := range spqrerror.ExistingErrorCodeMap {
		pl.counters[k] = &atomic.Uint64{}
	}

	/* PG errors, which are still very interesting for us.*/
	pl.counters[spqrerror.PG_PORTAL_DOES_NOT_EXISTS] = &atomic.Uint64{}
	pl.counters[spqrerror.PG_PREPARED_STATEMENT_DOES_NOT_EXISTS] = &atomic.Uint64{}

	pl.StartBackgroundHealthCheck()

	return pl
}
