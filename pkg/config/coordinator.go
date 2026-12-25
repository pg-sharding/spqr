package config

import (
	"fmt"
	"sync/atomic"
	"time"
)

var cfgCoordinator atomic.Pointer[Coordinator]

func init() {
	cfgCoordinator.Store(&Coordinator{})
}

type Coordinator struct {
	LogFileName   string `json:"log_filename" toml:"log_filename" yaml:"log_filename"`
	LogLevel      string `json:"log_level" toml:"log_level" yaml:"log_level"`
	PrettyLogging bool   `json:"pretty_logging" toml:"pretty_logging" yaml:"pretty_logging"`
	// QdbAddr is deprecated, use QdbAddrs instead
	QdbAddr              string               `json:"qdb_addr" toml:"qdb_addr" yaml:"qdb_addr"`
	QdbAddrs             []string             `json:"qdb_addrs" toml:"qdb_addrs" yaml:"qdb_addrs"`
	CoordinatorPort      string               `json:"coordinator_port" toml:"coordinator_port" yaml:"coordinator_port"`
	GrpcAPIPort          string               `json:"grpc_api_port" toml:"grpc_api_port" yaml:"grpc_api_port"`
	Host                 string               `json:"host" toml:"host" yaml:"host"`
	FrontendTLS          *TLSConfig           `json:"frontend_tls" yaml:"frontend_tls" toml:"frontend_tls"`
	ClientTLS            *GRPCClientTLSConfig `json:"client_tls" yaml:"client_tls" toml:"client_tls"`
	ServerTLS            *GRPCServerTLSConfig `json:"server_tls" yaml:"server_tls" toml:"server_tls"`
	FrontendRules        []*FrontendRule      `json:"frontend_rules" toml:"frontend_rules" yaml:"frontend_rules"`
	ShardDataCfg         string               `json:"shard_data" toml:"shard_data" yaml:"shard_data"`
	UseSystemdNotifier   bool                 `json:"use_systemd_notifier" toml:"use_systemd_notifier" yaml:"use_systemd_notifier"`
	SystemdNotifierDebug bool                 `json:"systemd_notifier_debug" toml:"systemd_notifier_debug" yaml:"systemd_notifier_debug"`
	IterationTimeout     time.Duration        `json:"iteration_timeout" toml:"iteration_timeout" yaml:"iteration_timeout"`
	LockIterationTimeout time.Duration        `json:"lock_iteration_timeout" toml:"lock_iteration_timeout" yaml:"lock_iteration_timeout"`
	EnableRoleSystem     bool                 `json:"enable_role_system" toml:"enable_role_system" yaml:"enable_role_system"`
	RolesFile            string               `json:"roles_file" toml:"roles_file" yaml:"roles_file"`

	EtcdMaxSendBytes           int           `json:"etcd_max_send_bytes" toml:"etcd_max_send_bytes" yaml:"etcd_max_send_bytes"`
	EtcdMaxTxnOps              int           `json:"etcd_max_txn_ops" toml:"etcd_max_txn_ops" yaml:"etcd_max_txn_ops"`
	DataMoveDisableTriggers    bool          `json:"data_move_disable_triggers" toml:"data_move_disable_triggers" yaml:"data_move_disable_triggers"`
	DataMoveBoundBatchSize     int64         `json:"data_move_bound_batch_size" toml:"data_move_bound_batch_size" yaml:"data_move_bound_batch_size"`
	DataMoveQueryLogLevel      string        `json:"data_move_query_log_level" toml:"data_move_query_log_level" yaml:"data_move_query_log_level"`
	DataMoveAwaitPIDException  string        `json:"data_move_await_pid_exception" toml:"data_move_await_pid_exception" yaml:"data_move_await_pid_exception"`
	DataMoveAwaitPIDTimeout    time.Duration `json:"data_move_await_pid_timeout" toml:"data_move_await_pid_timeout" yaml:"data_move_await_pid_timeout"`
	DataMoveOptimisticPIDAwait bool          `json:"data_move_optimistic_pid_await" toml:"data_move_optimistic_pid_await" yaml:"data_move_optimistic_pid_await"`
	DataMoveIdleInTxTimeout    string        `json:"data_move_idle_in_tx_timeout" toml:"data_move_idle_in_tx_timeout" yaml:"data_move_idle_in_tx_timeout"`
	DataMoveDisableLogs        bool          `json:"data_move_disable_logs" toml:"data_move_disable_logs" yaml:"data_move_disable_logs"`

	UseSPQRGuard             bool `json:"use_spqrguard" toml:"use_spqrguard" yaml:"use_spqrguard"`
	ForbidDirectShardQueries bool `json:"forbid_direct_shard_queries" toml:"forbid_direct_shard_queries" yaml:"forbid_direct_shard_queries"`

	WatchTaskGroups      bool `json:"watch_task_groups" toml:"watch_task_groups" yaml:"watch_task_groups"`
	RecoverKeyRangeMoves bool `json:"recover_key_range_moves" toml:"recover_key_range_moves" yaml:"recover_key_range_moves"`

	// gRPC keepalive settings for router connections
	// Prevents connections from being closed by network intermediaries during idle periods
	RouterKeepaliveTime    time.Duration `json:"router_keepalive_time" toml:"router_keepalive_time" yaml:"router_keepalive_time"`
	RouterKeepaliveTimeout time.Duration `json:"router_keepalive_timeout" toml:"router_keepalive_timeout" yaml:"router_keepalive_timeout"`
	AutoRebootstrap        bool          `json:"auto_rebootstrap" toml:"auto_rebootstrap" yaml:"auto_rebootstrap"`

	EnableICP bool `json:"enable_icp" toml:"enable_icp" yaml:"enable_icp"`
}

var _ Config = &Coordinator{}

func (c *Coordinator) ApplyDefaults() {
	c.DataMoveBoundBatchSize = 10_000
	c.DataMoveQueryLogLevel = "debug"
	c.DataMoveAwaitPIDException = "true"
	c.DataMoveAwaitPIDTimeout = time.Minute
	c.DataMoveOptimisticPIDAwait = true
	c.DataMoveIdleInTxTimeout = "0"
	c.WatchTaskGroups = true
	c.DataMoveQueryLogLevel = "none"
}

func (c *Coordinator) PostProcess() error {
	if err := c.ClientTLS.Validate(); err != nil {
		return fmt.Errorf("invalid client_tls: %w", err)
	}
	if err := c.ServerTLS.Validate(); err != nil {
		return fmt.Errorf("invalid server_tls: %w", err)
	}

	if c.QdbAddr != "" && c.QdbAddrs == nil {
		c.QdbAddrs = []string{c.QdbAddr}
	}

	return nil
}

// LoadCoordinatorCfg loads the coordinator configuration from the specified file path.
//
// Parameters:
//   - cfgPath (string): The path of the configuration file.
//
// Returns:
//   - string: JSON-formatted config
//   - error: An error if any occurred during the loading process.
func LoadCoordinatorCfg(cfgPath string, overrides ...func(*Coordinator)) (string, error) {
	cfgStr, err := loadRegistered(cfgPath, &cfgCoordinator, func(prev, c *Coordinator) error {
		if prev != nil {
			keepStartupSettings(prev, c)
		}
		for _, apply := range overrides {
			apply(c)
		}
		return nil
	})
	if err != nil {
		return "", err
	}

	// Roles config file may be specified in both router and coordinator configs
	// Router config should have priority over coordinator's one
	mu.RLock()
	_, routerRegistered := loadedConfigs[&cfgRouter]
	mu.RUnlock()
	if !routerRegistered {
		if err := loadDependentRegistered(&cfgCoordinator, &cfgShards, func(c *Coordinator) (*DatatransferConnections, error) {
			next := new(DatatransferConnections)
			if c.ShardDataCfg != "" {
				if err := readConfig(c.ShardDataCfg, next); err != nil {
					return nil, fmt.Errorf("load shard data file %q: %w", c.ShardDataCfg, err)
				}
			}
			return next, nil
		}); err != nil {
			return "", err
		}
	}

	if err := loadDependentRegistered(&cfgCoordinator, &cfgRoles, func(c *Coordinator) (*Roles, error) {
		return readRolesConfig(c.EnableRoleSystem, c.RolesFile)
	}); err != nil {
		return "", err
	}

	return cfgStr, nil
}

// Settings applied only at startup keep their values: the QDB lock is held under the startup address.
func keepStartupSettings(prev, loaded *Coordinator) {
	loaded.Host = prev.Host
	loaded.CoordinatorPort = prev.CoordinatorPort
	loaded.GrpcAPIPort = prev.GrpcAPIPort
	loaded.QdbAddr = prev.QdbAddr
	loaded.QdbAddrs = prev.QdbAddrs
	loaded.ServerTLS = prev.ServerTLS
	loaded.EtcdMaxSendBytes = prev.EtcdMaxSendBytes
	loaded.EtcdMaxTxnOps = prev.EtcdMaxTxnOps
	loaded.UseSystemdNotifier = prev.UseSystemdNotifier
}

// CoordinatorConfig returns a pointer to the Coordinator configuration.
//
// Returns:
//   - *Coordinator: a pointer to the Coordinator configuration.
func CoordinatorConfig() *Coordinator {
	return cfgCoordinator.Load()
}
