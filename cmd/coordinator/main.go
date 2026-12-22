package main

import (
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	_ "net/http/pprof"

	"github.com/pg-sharding/spqr/coordinator/app"
	coord "github.com/pg-sharding/spqr/coordinator/pkg"
	"github.com/pg-sharding/spqr/pkg"
	"github.com/pg-sharding/spqr/pkg/config"

	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/qdb"
	spqrparser "github.com/pg-sharding/spqr/yacc/console"
	"github.com/spf13/cobra"
)

var (
	cfgPath       string
	lcfgPath      string
	qdbImpl       string
	gomaxprocs    int
	prettyLogging bool
	logLevel      string
)

func getMaxTxnBatchSize(configCoord *config.Coordinator) uint16 {
	maxTxnBatchSize := qdb.DefaultMaxTxnSize
	if configCoord.EtcdMaxTxnOps > math.MaxUint16 {
		maxTxnBatchSize = math.MaxUint16
	} else if configCoord.EtcdMaxTxnOps > 0 {
		maxTxnBatchSize = uint16(configCoord.EtcdMaxTxnOps)
	}
	spqrlog.Zero.Info().Str("maxTxnBatchSize", fmt.Sprintf("%d", maxTxnBatchSize))
	return maxTxnBatchSize
}

func loadCoordinatorConfig(cmd *cobra.Command) error {
	apply := func(c *config.Coordinator) {
		if logLevel != "" {
			c.LogLevel = logLevel
		}
		if cmd.Flags().Changed("pretty-log") {
			c.PrettyLogging = prettyLogging
		}
	}
	cfgStr, err := config.LoadCoordinatorCfg(cfgPath, apply)
	if err != nil {
		return err
	}
	log.Println("Running config:", cfgStr)

	return nil
}

func loadRolesConfig() error {
	if !config.CoordinatorConfig().EnableRoleSystem {
		return nil
	}
	if config.CoordinatorConfig().RolesFile == "" {
		return fmt.Errorf("role system enabled but no roles file specified, see `enable_role_system` and `roles_file` in config")
	}
	rolesCfgStr, err := config.LoadRolesCfg(config.CoordinatorConfig().RolesFile)
	if err != nil {
		return err
	}
	log.Println("Running roles config:", rolesCfgStr)
	return nil
}

func reloadLogger() error {
	cfg := config.CoordinatorConfig()
	return spqrlog.TryReloadLogger(cfg.LogFileName, cfg.LogLevel, false, cfg.PrettyLogging, config.LoggerConfig().DiodeSize, config.LoggerConfig().PollInterval)
}

func reloadConfig(coordinator *coord.ClusteredCoordinator) error {
	prev := config.CoordinatorConfig()
	if err := config.RereadAllConfigs(); err != nil {
		return err
	}
	cfg := config.CoordinatorConfig()
	if !prev.EnableRoleSystem || prev.RolesFile != cfg.RolesFile {
		if err := loadRolesConfig(); err != nil {
			return err
		}
	}
	return errors.Join(reloadLogger(), coordinator.Reload())
}

var rootCmd = &cobra.Command{
	Use:   "spqr-coordinator --config `path-to-config`",
	Short: "spqr-coordinator",
	Long:  "spqr-coordinator",
	CompletionOptions: cobra.CompletionOptions{
		DisableDefaultCmd: true,
	},
	Version:       pkg.SpqrVersionRevision,
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, _ []string) error {
		if err := loadCoordinatorConfig(cmd); err != nil {
			return err
		}
		if err := loadRolesConfig(); err != nil {
			return err
		}
		if config.CoordinatorConfig().ShardDataCfg != "" {
			if _, err := config.LoadShardDataConfig(config.CoordinatorConfig().ShardDataCfg); err != nil {
				return err
			}
		}

		lcfgStr, err := config.LoadLoggerCfg(lcfgPath)
		if err != nil {
			return err
		}
		log.Println("Running logger config:", lcfgStr)

		if err := reloadLogger(); err != nil {
			log.Fatal(err)
		}

		if err := spqrparser.InitHelpRegistry(); err != nil {
			spqrlog.Zero.Warn().Err(err).Msg("failed to initialize help registry")
		}

		if gomaxprocs > 0 {
			runtime.GOMAXPROCS(gomaxprocs)
		}

		db, err := qdb.NewXQDB(qdbImpl)
		if err != nil {
			return err
		}

		// frontend
		frTLS, err := config.CoordinatorConfig().FrontendTLS.Init(config.CoordinatorConfig().Host)
		if err != nil {
			return fmt.Errorf("init frontend TLS: %w", err)
		}

		maxTxnBatchSize := getMaxTxnBatchSize(config.CoordinatorConfig())

		coordinator, err := coord.NewClusteredCoordinator(frTLS, db, maxTxnBatchSize)
		if err != nil {
			return err
		}

		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGHUP, syscall.SIGUSR1)
		go func() {
			for {
				s := <-sigs
				spqrlog.Zero.Info().Str("signal", s.String()).Msg("received signal")

				switch s {
				case syscall.SIGUSR1:
					if err := reloadLogger(); err != nil {
						spqrlog.Zero.Error().Err(err).Msg("failed to reload logger")
					}
				case syscall.SIGHUP:
					if err := reloadConfig(coordinator); err != nil {
						spqrlog.Zero.Error().Err(err).Msg("failed to reload config")
					}
				default:
					return
				}
			}
		}()

		app, err := app.NewApp(coordinator)
		if err != nil {
			return err
		}
		// run pprof without wait group
		go func() {
			if err := http.ListenAndServe("localhost:6060", nil); err != nil {
				spqrlog.Zero.Error().Err(err).Msg("pprof server failed")
			}
		}()
		return app.Run(true)
	},
}

var testCmd = &cobra.Command{
	Use:   "test-config {path-to-config | -c path-to-config}",
	Short: "Load, validate and print the given config file",
	RunE: func(_ *cobra.Command, args []string) error {
		if len(args) > 0 {
			cfgPath = args[0]
		}
		cfgStr, err := config.LoadCoordinatorCfg(cfgPath)
		if err != nil {
			return err
		}
		fmt.Println(cfgStr)
		return nil
	},
}

func init() {
	rootCmd.PersistentFlags().StringVarP(&cfgPath, "config", "c", "/etc/spqr/coordinator.yaml", "path to config file")
	rootCmd.PersistentFlags().StringVarP(&lcfgPath, "logger-config", "", "", "path to logger config file")
	rootCmd.PersistentFlags().StringVarP(&qdbImpl, "qdb-impl", "", "etcd", "which implementation of QDB to use")
	rootCmd.PersistentFlags().IntVarP(&gomaxprocs, "gomaxprocs", "", 0, "GOMAXPROCS value")
	rootCmd.PersistentFlags().StringVarP(&logLevel, "log-level", "l", "", "overload for `log_level` option in router config")
	rootCmd.PersistentFlags().BoolVarP(&prettyLogging, "pretty-log", "P", false, "enables pretty logging")

	rootCmd.AddCommand(testCmd)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		spqrlog.Zero.Error().Err(err).Msg("")
	}
}
