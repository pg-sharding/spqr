package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Check that cli flags override config and that reload keeps startup-only settings
func TestLoadCoordinatorConfig(t *testing.T) {
	prevCfg := *config.CoordinatorConfig()
	prevPath, prevLevel, prevPretty := cfgPath, logLevel, prettyLogging
	t.Cleanup(func() {
		*config.CoordinatorConfig() = prevCfg
		cfgPath, logLevel, prettyLogging = prevPath, prevLevel, prevPretty
	})

	cfgPath = filepath.Join(t.TempDir(), "coordinator.yaml")
	const cfgFormat = `
log_level: info
pretty_logging: false
grpc_api_port: %q
`
	require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, cfgFormat, "7003"), 0o600))

	cmd := &cobra.Command{}
	cmd.Flags().BoolVarP(&prettyLogging, "pretty-log", "P", false, "")

	require.NoError(t, loadCoordinatorConfig(cmd, config.LoadCoordinatorCfg))
	assert.Equal(t, "info", config.CoordinatorConfig().LogLevel)
	assert.False(t, config.CoordinatorConfig().PrettyLogging)

	logLevel = "debug"
	require.NoError(t, cmd.Flags().Set("pretty-log", "true"))
	require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, cfgFormat, "7999"), 0o600))

	require.NoError(t, loadCoordinatorConfig(cmd, config.ReloadCoordinatorCfg))
	assert.Equal(t, "debug", config.CoordinatorConfig().LogLevel)
	assert.True(t, config.CoordinatorConfig().PrettyLogging)
	assert.Equal(t, "7003", config.CoordinatorConfig().GrpcAPIPort)
}

func TestPrettyLoggingConfigAndFlagPriority(t *testing.T) {
	tests := []struct {
		name           string
		configValue    bool
		flagPassed     bool
		flagValue      bool
		expectedResult bool
	}{
		{"DefaultNoConfigNoFlag", false, false, false, false},
		{"ConfigTrueNoFlag", true, false, false, true},
		{"ConfigFalseFlagTrue", false, true, true, true},
		{"ConfigTrueFlagFalse", true, true, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Coordinator{
				PrettyLogging: tt.configValue,
			}

			cmd := &cobra.Command{}
			var prettyLog bool
			cmd.Flags().BoolVarP(&prettyLog, "pretty-log", "P", false, "")

			if tt.flagPassed {
				value := "false"
				if tt.flagValue {
					value = "true"
				}
				if err := cmd.Flags().Set("pretty-log", value); err != nil {
					t.Fatalf("failed to set flag: %v", err)
				}
				prettyLog = tt.flagValue
			}

			if cmd.Flags().Changed("pretty-log") {
				cfg.PrettyLogging = prettyLog
			}

			if cfg.PrettyLogging != tt.expectedResult {
				t.Fatalf("expected PrettyLogging=%v, got %v", tt.expectedResult, cfg.PrettyLogging)
			}
		})
	}
}
