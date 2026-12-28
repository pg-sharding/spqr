package topology

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
)

const ShardHostValidationTimeout = 3 * time.Second

func validShardHostAddress(ctx context.Context, address string) bool {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	number, err := net.DefaultResolver.LookupPort(ctx, "tcp", port)
	return err == nil && number > 0
}

func ValidateDataShardHosts(ctx context.Context, shard *DataShard) error {
	return shard.ValidateHosts(ctx, true)
}

func (shard *DataShard) ValidateHosts(ctx context.Context, checkReachability bool) error {
	if shard == nil {
		return spqrerror.New(spqrerror.SPQR_INVALID_REQUEST, "shard definition is nil")
	}

	hosts, err := HostsFromOptions(shard.Options())
	if err != nil {
		return err
	}
	if len(hosts) == 0 {
		return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "shard %q has no valid hosts configured", shard.ID)
	}
	for _, host := range hosts {
		if !validShardHostAddress(ctx, host.Address) {
			return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "invalid shard host address %q", host.Address)
		}
	}
	if !checkReachability {
		return nil
	}

	dialer := &net.Dialer{Timeout: ShardHostValidationTimeout}
	errCh := make(chan error, len(hosts))
	var wg sync.WaitGroup

	for _, host := range hosts {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			conn, err := dialer.DialContext(ctx, "tcp", h)
			if err != nil {
				errCh <- spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "shard host %q is not reachable: %v", h, err)
				return
			}
			if err := conn.Close(); err != nil {
				spqrlog.Zero.Warn().Err(err).Str("host", h).Msg("failed to close validation connection to shard host")
			}
		}(host.Address)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}

	return nil
}
