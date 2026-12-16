package app

import (
	"context"
	"fmt"
	"net"
	"os"
	"path"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	protovalidate_middleware "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	reuse "github.com/libp2p/go-reuseport"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/grpccreds"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	rgrpc "github.com/pg-sharding/spqr/router/grpc"
	"github.com/pg-sharding/spqr/router/instance"
	"github.com/pg-sharding/spqr/router/port"
	"github.com/pg-sharding/spqr/router/recovery"
	"google.golang.org/grpc"
)

type App struct {
	spqr *instance.InstanceImpl
}

func NewApp(sg *instance.InstanceImpl) (*App, error) {
	return &App{spqr: sg}, nil
}

func (app *App) ServeRouter(ctx context.Context) error {
	var lwg sync.WaitGroup

	listen := map[string]port.RouterPortType{
		net.JoinHostPort(config.RouterConfig().Host, config.RouterConfig().RouterPort): port.DefaultRouterPortType,
	}

	if config.RouterConfig().RouterROPort != "" {
		listen[net.JoinHostPort(config.RouterConfig().Host, config.RouterConfig().RouterROPort)] = port.RORouterPortType
	}

	lwg.Add(len(listen))

	for addr, portType := range listen {
		go func(address string, pt port.RouterPortType) {
			defer lwg.Done()
			var listener net.Listener
			var err error

			if config.RouterConfig().ReusePort {
				listener, err = reuse.Listen("tcp", address)
				if err != nil {
					spqrlog.Zero.Info().Err(err).Msg("failed to listen psql")
					return
				}
			} else {
				listener, err = net.Listen("tcp", address)
				if err != nil {
					spqrlog.Zero.Info().Err(err).Msg("failed to listen psql")
					return
				}
			}
			defer func(listener net.Listener) {
				_ = listener.Close()
			}(listener)

			spqrlog.Zero.Info().
				Str("address", address).
				Msg("SPQR Router is ready by postgresql proto")
			err = app.spqr.Run(ctx, listener, pt)
			if err != nil {
				spqrlog.Zero.Error().
					Err(err).
					Msg("SPQR Router due to error")
			}
		}(addr, portType)
	}
	lwg.Wait()

	return nil
}

func (app *App) ServeAdminConsole(ctx context.Context) error {
	address := net.JoinHostPort(config.RouterConfig().Host, config.RouterConfig().AdminConsolePort)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer func(listener net.Listener) {
		_ = listener.Close()
	}(listener)

	spqrlog.Zero.Info().
		Str("address", address).
		Msg("SPQR Administrative Console is ready on")
	return app.spqr.RunAdm(ctx, listener)
}

// ServeGrpcAPI starts the router admin gRPC API on GrpcListenHost and GrpcAPIPort.
func (app *App) ServeGrpcAPI(ctx context.Context) error {
	address := net.JoinHostPort(config.RouterConfig().GrpcListenHost(), config.RouterConfig().GrpcAPIPort)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	options, err := app.grpcOptions()
	if err != nil {
		_ = listener.Close()
		return err
	}
	server := grpc.NewServer(options...)
	rgrpc.Register(server, app.spqr.Qrouter, app.spqr.Mgr, app.spqr.RuleRouter)
	spqrlog.Zero.Info().
		Str("address", address).
		Msg("SPQR GRPC API is ready on")
	go func() {
		_ = server.Serve(listener)
	}()

	<-ctx.Done()
	server.GracefulStop()
	return nil
}

func (app *App) ServiceUnixSocket(ctx context.Context) error {
	directory := config.RouterConfig().UnixSocketDir
	if directory == "" {
		directory = config.UnixSocketDirectory
	}
	if err := os.MkdirAll(directory, 0777); err != nil {
		return err
	}
	socketPath := path.Join(directory, fmt.Sprintf(".s.PGSQL.%s", config.RouterConfig().RouterPort))
	lAddr := &net.UnixAddr{Name: socketPath, Net: "unix"}
	listener, err := net.ListenUnix("unix", lAddr)
	if err != nil {
		return err
	}
	defer func(listener net.Listener) {
		_ = listener.Close()
	}(listener)

	spqrlog.Zero.Info().
		Msg("SPQR Router is ready by unix socket")
	go func() {
		_ = app.spqr.Run(ctx, listener, port.UnixSocketPortType)
	}()

	<-ctx.Done()
	return nil
}

func (app *App) ServeWD(ctx context.Context) error {
	wd, err := recovery.NewTwoPCWatchDog(recovery.GetWatchdogBackendRules(), topology.TopMgr)

	if err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			spqrlog.Zero.Info().Msg("recovery watchdog done")
			return nil
		default:
			_, err := wd.RecoverDistributedTx(ctx)
			if err != nil {
				spqrlog.Zero.Error().Err(err).Msg("failed to recover distributed transactions")
			}

			if config.RouterConfig().TxDataTTL != 0 {
				if _, err := wd.CleanUpOldTXs(ctx); err != nil {
					spqrlog.Zero.Error().Err(err).Msg("failed to clean up outdated two-phase commit transaction data")
				}
			}

			/* wait for some period of time */
			time.Sleep(config.ValueOrDefaultDuration(config.RouterConfig().WatchdogSleepInterval, time.Second))
		}
	}
}

func (app *App) grpcOptions() ([]grpc.ServerOption, error) {
	serverOptions, err := grpccreds.ServerOptions(config.CoordinatorConfig().ServerTLS)
	if err != nil {
		return nil, fmt.Errorf("init router gRPC server TLS: %w", err)
	}

	validator, err := protovalidate.New()
	if err != nil {
		return nil, err
	}

	serverOptions = append(serverOptions, grpc.ChainUnaryInterceptor(
		spqrerror.UnaryServerInterceptor,
		protovalidate_middleware.UnaryServerInterceptor(validator),
	))

	return serverOptions, nil
}
