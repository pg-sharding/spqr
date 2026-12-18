package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"syscall"

	coordApp "github.com/pg-sharding/spqr/coordinator/app"
	coord "github.com/pg-sharding/spqr/coordinator/pkg"
	"github.com/pg-sharding/spqr/pkg"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/datatransfers"
	"github.com/pg-sharding/spqr/pkg/metrics"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/router_util"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/app"
	"github.com/pg-sharding/spqr/router/instance"
	spqrparser "github.com/pg-sharding/spqr/yacc/console"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sevlyar/go-daemon"
	"github.com/spf13/cobra"
)

var (
	rcfgPath string
	ccfgPath string
	lcfgPath string

	logLevel                string
	memqdbBackupPath        string
	routerPort              int
	routerROPort            int
	adminPort               int
	grpcPort                int
	defaultRouteBehaviour   string
	pgAdvisoryLockBehaviour string

	enhancedMultishardProcessing bool

	displayGreeting bool

	showNoticeMessages bool
	pgprotoDebug       bool
	profileFile        string
	cpuProfile         bool
	memProfile         bool

	qdbImpl       string
	daemonize     bool
	console       bool
	prettyLogging bool
	gomaxprocs    int

	withCoord    bool
	useCoordInit bool

	rootCmd = &cobra.Command{
		Use:   "spqr-router run --config `path-to-config-folder`",
		Short: "spqr-router",
		Long:  "spqr-router",
		CompletionOptions: cobra.CompletionOptions{
			DisableDefaultCmd: true,
		},
		Version:       pkg.SpqrVersionRevision,
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	startupOverrides Overrides
)

func getMaxTxnBatchSize(configRouter *config.Router, configCoord *config.Coordinator) uint16 {
	maxTxnBatchSize := qdb.DefaultMaxTxnSize
	if configRouter.QdbMaxTxnOps > 0 {
		maxTxnBatchSize = uint16(configRouter.QdbMaxTxnOps)
	}
	// The coordinator option EtcdMaxTxnOps has a stronger effect than the router option QdbMaxTxnOps.
	if configCoord != nil && configCoord.EtcdMaxTxnOps > 0 {
		if configCoord.EtcdMaxTxnOps > math.MaxUint16 {
			maxTxnBatchSize = math.MaxUint16
		} else {
			maxTxnBatchSize = uint16(configCoord.EtcdMaxTxnOps)
		}
	}
	spqrlog.Zero.Info().Str("maxTxnBatchSize", fmt.Sprintf("%d", maxTxnBatchSize))
	return maxTxnBatchSize
}

func setupMetrics() *metrics.RouterMetricRegistry {
	promRegistry := prometheus.NewRegistry()
	metricRegistry := metrics.NewRouterMetricRegistry(promRegistry)
	if config.RouterConfig().UseMetrics {
		metricPath := config.RouterConfig().MetricPath
		metricPort := config.RouterConfig().MetricPort
		if metricPath == "" {
			metricPath = metrics.DefaultMetricPath
		}

		if err := metrics.Start(metricRegistry, metricPath, metricPort); err != nil {
			spqrlog.Zero.Error().Err(err).Msg("metric server is not started")
		} else {
			spqrlog.Zero.Info().Str("path", metricPath).Str("port", metricPort).Msg("Metrics available")
		}
	}
	return metricRegistry
}

func init() {
	// Router and coordinator config paths
	rootCmd.PersistentFlags().StringVarP(&rcfgPath, "config", "c", "/etc/spqr/router.yaml", "path to router config file")
	rootCmd.PersistentFlags().StringVarP(&ccfgPath, "coordinator-config", "", "/etc/spqr/coordinator.yaml", "path to coordinator config file")
	rootCmd.PersistentFlags().StringVarP(&lcfgPath, "logger-config", "", "", "path to logger config file")
	rootCmd.PersistentFlags().BoolVarP(&withCoord, "with-coordinator", "", false, "start spqr coordinator in separate goroutine")

	// Overload for values from the config file
	rootCmd.PersistentFlags().StringVarP(&logLevel, "log-level", "l", "", "overload for `log_level` option in router config")
	rootCmd.PersistentFlags().StringVarP(&memqdbBackupPath, "memqdb-backup-path", "", "", "overload for `memqdb_backup_path` option in router config")
	rootCmd.PersistentFlags().IntVarP(&routerPort, "router-port", "", 0, "overload for `router_port` option in router config")
	rootCmd.PersistentFlags().IntVarP(&routerROPort, "router-ro-port", "", 0, "overload for `router_ro_port` option in router config")
	rootCmd.PersistentFlags().IntVarP(&adminPort, "admin-port", "", 0, "overload for `admin_console_port` option in router config")
	rootCmd.PersistentFlags().IntVarP(&grpcPort, "grpc-port", "", 0, "overload for `grpc_api_port` option in router config")
	rootCmd.PersistentFlags().StringVarP(&defaultRouteBehaviour, "default-route-behaviour", "", "", "overload for `default_route_behaviour` option in router config")
	rootCmd.PersistentFlags().StringVarP(&pgAdvisoryLockBehaviour, "advisory-lock-behaviour", "", "", "overload for `advisory_lock_behaviour` option in router config")
	rootCmd.PersistentFlags().BoolVarP(&showNoticeMessages, "show-notice-messages", "", false, "overload for `show_notice_messages` option in router config")
	rootCmd.PersistentFlags().BoolVarP(&pgprotoDebug, "pgproto-debug", "", false, "overload for `pgproto_debug` option in router config")

	// Flags for profiling and debug
	rootCmd.PersistentFlags().StringVarP(&profileFile, "profile-file", "p", "/etc/spqr/router.prof", "path to profile file")
	rootCmd.PersistentFlags().BoolVar(&cpuProfile, "cpu-profile", false, "profile cpu or not")
	rootCmd.PersistentFlags().BoolVar(&memProfile, "mem-profile", false, "profile mem or not")

	// Other flags
	rootCmd.PersistentFlags().StringVarP(&qdbImpl, "qdb-impl", "", "etcd", "which implementation of QDB to use")
	rootCmd.PersistentFlags().BoolVarP(&daemonize, "daemonize", "d", false, "run as a daemon or not. Opposite of `console`")
	rootCmd.PersistentFlags().BoolVarP(&console, "console", "", false, "run as a console app or not. Opposite of `daemonize`")
	rootCmd.PersistentFlags().BoolVarP(&prettyLogging, "pretty-log", "P", false, "enables pretty logging")
	rootCmd.PersistentFlags().IntVarP(&gomaxprocs, "gomaxprocs", "", 0, "GOMAXPROCS value")

	// Query processing
	rootCmd.PersistentFlags().BoolVarP(&enhancedMultishardProcessing, "enhanced_multishard_processing", "e", false, "enables SPQR query processing engine V2")

	rootCmd.PersistentFlags().BoolVarP(&useCoordInit, "use_coordinator_init", "", false, "do use coordinator based metadata initialization")

	// console defaults
	rootCmd.PersistentFlags().BoolVarP(&displayGreeting, "display_greeting", "", true, "enables SPQR console greeting")

	rootCmd.AddCommand(runCmd)
	rootCmd.AddCommand(testCmd)
}

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "run router",
	RunE: func(_ *cobra.Command, args []string) error {
		startupOverrides = collectOverrides(rootCmd)
		apply := func(cfg *config.Router) error { return ApplyOverrides(cfg, startupOverrides, qdbImpl) }
		_, err := config.LoadRouterCfg(rcfgPath, apply)
		if err != nil {
			return err
		}

		topology.InitShardMapping(topology.DataShardMapFromConfig(config.RouterConfig().ShardMapping))

		if config.RouterConfig().EnableRoleSystem {
			if config.RouterConfig().RolesFile == "" {
				return fmt.Errorf("role system enabled but no roles file specified, see `enable_role_system` and `roles_file` in config")
			}
			rolesCfgStr, err := config.LoadRolesCfg(config.RouterConfig().RolesFile)
			if err != nil {
				return err
			}
			log.Println("Running roles config:", rolesCfgStr)
		}

		if err := apply(config.RouterConfig()); err != nil {
			return err
		}

		lcfgStr, err := config.LoadLoggerCfg(lcfgPath)
		if err != nil {
			return err
		}
		log.Println("Running logger config:", lcfgStr)

		router_util.ReloadRotateLog()

		if err := spqrparser.InitHelpRegistry(); err != nil {
			spqrlog.Zero.Warn().Err(err).Msg("failed to initialize help registry")
		}

		if err := logEffectiveConfig(config.RouterConfig()); err != nil {
			return err
		}

		if config.RouterConfig().StoreTxDataPostgresql && !config.RouterConfig().UseCoordinatorInit {
			return fmt.Errorf("cannot store two-phase tx data in postgresql when running without coordinator config")
		}

		if config.RouterConfig().WithCoordinatorConfig() {
			var err error
			cfgStr, err := config.LoadCoordinatorCfg(ccfgPath)
			if err != nil {
				return err
			}
			log.Println("Running coordinator config:", cfgStr)
		}

		if console && daemonize {
			return fmt.Errorf("simultaneous use of `console` and `daemonize`. Abort")
		}

		if !console && (config.RouterConfig().Daemonize || daemonize) {
			ctx := &daemon.Context{
				PidFileName: config.RouterConfig().PidFileName,
				PidFilePerm: 0644,
				WorkDir:     "./",
				Umask:       027,
				Args:        args,
			}

			d, err := ctx.Reborn()
			if err != nil {
				spqrlog.Zero.Fatal().Err(err).Msg("unable to run")
			}
			if d != nil {
				return nil
			}

			defer func() {
				if err := ctx.Release(); err != nil {
					spqrlog.Zero.Error().Msg("")
					spqrlog.Zero.Error().Err(err).Msg("")
				}
			}()

			spqrlog.Zero.Debug().Msg("daemon started")
		}

		if config.RouterConfig().UseCoordinatorInit && config.RouterConfig().UseInitSQL {
			return fmt.Errorf("cannot use initSQL and coordinator-based init simultaneously")
		}

		ctx, cancelCtx := context.WithCancel(context.Background())
		defer cancelCtx()

		var pprofCPUFile *os.File
		var pprofMemFile *os.File

		if cpuProfile {
			spqrlog.Zero.Info().Msg("starting cpu profile")
			pprofCPUFile, err = os.Create(path.Join(path.Dir(profileFile), "cpu"+path.Base(profileFile)))

			if err != nil {
				spqrlog.Zero.Info().
					Err(err).
					Msg("got an error while starting cpu profile")
				return err
			}

			if err := pprof.StartCPUProfile(pprofCPUFile); err != nil {
				spqrlog.Zero.Info().
					Err(err).
					Msg("got an error while starting cpu profile")
				return err
			}
		}

		if memProfile {
			spqrlog.Zero.Info().Msg("starting mem profile")
			pprofMemFile, err = os.Create(path.Join(path.Dir(profileFile), "mem"+path.Base(profileFile)))
			if err != nil {
				spqrlog.Zero.Info().
					Err(err).
					Msg("got an error while starting mem profile")
				return err
			}
		}

		if gomaxprocs > 0 {
			runtime.GOMAXPROCS(gomaxprocs)
		}

		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGUSR1, syscall.SIGUSR2)

		/* will change on reload */
		config.RouterConfig().PgprotoDebug = config.RouterConfig().PgprotoDebug || pgprotoDebug
		config.RouterConfig().ShowNoticeMessages = config.RouterConfig().ShowNoticeMessages || showNoticeMessages

		metricRegistry := setupMetrics()
		maxTxnBatchSize := getMaxTxnBatchSize(config.RouterConfig(), config.CoordinatorConfig())
		router, err := instance.NewRouter(ctx, os.Getenv("NOTIFY_SOCKET"), maxTxnBatchSize, metricRegistry)
		if err != nil {
			return fmt.Errorf("router failed to start: %w", err)
		}

		app, err := app.NewApp(router)
		if err != nil {
			return err
		}

		if !config.RouterConfig().WithCoordinator && rcfgPath != "" {
			if err := datatransfers.LoadConfig(rcfgPath); err != nil {
				return err
			}
		}
		var coordinator atomic.Pointer[coord.ClusteredCoordinator]
		if config.RouterConfig().WithCoordinator {
			go func() {
				if err := func() error {
					db, err := qdb.NewXQDB(qdbImpl)
					if err != nil {
						return err
					}

					frTLS, err := config.CoordinatorConfig().FrontendTLS.Init(config.CoordinatorConfig().Host)
					if err != nil {
						return fmt.Errorf("init frontend TLS: %w", err)
					}

					coord, err := coord.NewClusteredCoordinator(frTLS, db, maxTxnBatchSize)
					if err != nil {
						return err
					}
					coordinator.Store(coord)

					app, err := coordApp.NewApp(coord)
					if err != nil {
						return err
					}
					return app.Run(false)
				}(); err != nil {
					spqrlog.Zero.Error().Err(err).Msg("")
				}
			}()
		}
		go func() {
			defer cancelCtx()
			for {
				s := <-sigs
				spqrlog.Zero.Info().Str("signal", s.String()).Msg("received signal")

				switch s {
				case syscall.SIGUSR1:
					router_util.ReloadRotateLog()
				case syscall.SIGUSR2:
					if cpuProfile {
						// write profile
						pprof.StopCPUProfile()
						spqrlog.Zero.Info().Str("fname", pprofCPUFile.Name()).Msg("writing cpu prof")

						if err := pprofCPUFile.Close(); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
					}
					if memProfile {
						// write profile
						spqrlog.Zero.Info().Str("fname", pprofMemFile.Name()).Msg("writing mem prof")

						if err := pprof.WriteHeapProfile(pprofMemFile); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
						if err := pprofMemFile.Close(); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
					}
					return
				case syscall.SIGHUP:
					// reread config file
					err := config.RereadAllConfigs()
					if err != nil {
						spqrlog.Zero.Error().Err(err).Msg("failed to reread configs")
						continue
					}
					err = router.RuleRouter.Reload()
					if err != nil {
						spqrlog.Zero.Error().Err(err).Msg("failed to reload configs")
						continue
					}
					if coord := coordinator.Load(); config.RouterConfig().WithCoordinator && coord != nil {
						if err := coord.Reload(); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("failed to reload coordinator")
							continue
						}
					}

					session.InitGUCs()

					if err := instance.NewAutoConfBootstrapper(config.RouterConfig().AutoConf).InitializeMetadata(ctx, router); err != nil {
						/*  Erroneous autoconf file, log and ignore. */

						spqrlog.Zero.Error().Err(err).Msg("failed apply autoconf")
					}

					if err := logEffectiveConfig(config.RouterConfig()); err != nil {
						spqrlog.Zero.Error().Err(err).Msg("failed to print running config")
					}

				case syscall.SIGINT, syscall.SIGTERM:

					if cpuProfile {
						// write profile
						pprof.StopCPUProfile()

						spqrlog.Zero.Info().Msg("writing cpu prof")
						if err := pprofCPUFile.Close(); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
					}

					if memProfile {
						// write profile
						spqrlog.Zero.Info().Msg("writing mem prof")

						if err := pprof.WriteHeapProfile(pprofMemFile); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
						if err := pprofMemFile.Close(); err != nil {
							spqrlog.Zero.Error().Err(err).Msg("")
						}
					}
					return
				default:
					return
				}
			}
		}()

		/* initialize GUC boot values from config */
		session.InitGUCs()

		/* initialize metadata */
		if config.RouterConfig().UseInitSQL {
			i := instance.NewInitSQLMetadataBootstrapper(config.RouterConfig().InitSQL, config.RouterConfig().ExitOnInitSQLError)
			if err := i.InitializeMetadata(ctx, router); err != nil {
				return err
			}
		} else if config.RouterConfig().UseCoordinatorInit {
			e := instance.NewEtcdMetadataBootstrapper(config.CoordinatorConfig().QdbAddrs)
			if err := e.InitializeMetadata(ctx, router); err != nil {
				return err
			}
		} else {
			/* TODO: maybe error-out? */
			router.Initialize()
		}

		if err := instance.NewAutoConfBootstrapper(config.RouterConfig().AutoConf).InitializeMetadata(ctx, router); err != nil {
			/*  Erroneous autoconf file, do not operate. */
			return err
		}

		errCh := make(chan error)

		go func() {
			for {
				err := <-errCh

				spqrlog.Zero.Error().Err(err).Msg("exiting")
				spqrlog.CloseLogger()
				spqrlog.CloseWdLogger()

				/* XXXX: be slightly tidier here*/
				os.Exit(1)
			}
		}()

		wg := &sync.WaitGroup{}

		wg.Add(1)
		go func(wg *sync.WaitGroup) {
			err := app.ServeRouter(ctx)
			if err != nil {
				spqrlog.Zero.Error().Err(err).Msg("failed to serve SQL console")
				errCh <- err
			}
			wg.Done()
		}(wg)

		wg.Add(1)
		go func(wg *sync.WaitGroup) {
			err := app.ServeGrpcAPI(ctx)
			if err != nil {
				spqrlog.Zero.Error().Err(err).Msg("failed to serve gRPC API")
				errCh <- err
			}
			wg.Done()
		}(wg)

		wg.Add(1)
		go func(wg *sync.WaitGroup) {
			err := app.ServeAdminConsole(ctx)
			if err != nil {
				spqrlog.Zero.Error().Err(err).Msg("failed to serve SQL administrative console")
				errCh <- err
			}
			wg.Done()
		}(wg)

		wg.Add(1)
		go func(wg *sync.WaitGroup) {
			err := app.ServiceUnixSocket(ctx)
			if err != nil {
				spqrlog.Zero.Error().Err(err).Msg("failed to serve unix socket")
				errCh <- err
			}
			wg.Done()
		}(wg)

		/* should we run two phase watchdog? */
		if config.RouterConfig().EnableTwoPhaseWD {
			wg.Add(1)

			/* XXX: configure more that one watchdog? */

			go func(wg *sync.WaitGroup) {
				err := app.ServeWD(ctx)
				if err != nil {
					spqrlog.Zero.Error().Err(err).Msg("failed to serve recovery watchdog")
					errCh <- err
				}
				wg.Done()
			}(wg)
		}

		// run pprof without wait group
		go func() {
			if err := http.ListenAndServe("localhost:6060", nil); err != nil {
				spqrlog.Zero.Error().Err(err).Msg("pprof server failed")
			}
		}()

		wg.Wait()

		return nil
	},
}

var testCmd = &cobra.Command{
	Use:   "test-config {path-to-config | -c path-to-config}",
	Short: "Load, validate and print the given config file",
	RunE: func(_ *cobra.Command, args []string) error {
		if len(args) > 0 {
			rcfgPath = args[0]
		}
		cfgStr, err := config.LoadRouterCfg(rcfgPath)
		if err != nil {
			return err
		}
		topology.InitShardMapping(topology.DataShardMapFromConfig(config.RouterConfig().ShardMapping))
		fmt.Println(cfgStr)
		return nil
	},
}

func main() {
	defer spqrlog.CloseLogger()
	defer spqrlog.CloseWdLogger()
	if err := rootCmd.Execute(); err != nil {
		spqrlog.Zero.Fatal().Err(err).Msg("")
	}
}
