package rulemgr

import (
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/router/route"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseRules(t *testing.T) {
	tests := []struct {
		name              string
		frontendRules     []*config.FrontendRule
		backendRules      []*config.BackendRule
		wantFrontendRules map[route.Key]*config.FrontendRule
		wantBackendRules  map[route.Key]*config.BackendRule
		wantDefaultFR     *config.FrontendRule
		wantDefaultBR     *config.BackendRule
	}{
		{
			name:              "empty rules",
			frontendRules:     []*config.FrontendRule{},
			backendRules:      []*config.BackendRule{},
			wantFrontendRules: map[route.Key]*config.FrontendRule{},
			wantBackendRules:  map[route.Key]*config.BackendRule{},
			wantDefaultFR:     nil,
			wantDefaultBR:     nil,
		},
		{
			name:              "nil rules",
			frontendRules:     nil,
			backendRules:      nil,
			wantFrontendRules: map[route.Key]*config.FrontendRule{},
			wantBackendRules:  map[route.Key]*config.BackendRule{},
			wantDefaultFR:     nil,
			wantDefaultBR:     nil,
		},
		{
			name: "single rules with defaults",
			frontendRules: []*config.FrontendRule{
				{
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
				{
					Usr:         "default",
					DB:          "default",
					PoolDefault: true,
				},
			},
			backendRules: []*config.BackendRule{
				{
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
				{
					Usr:         "default",
					DB:          "default",
					PoolDefault: true,
				},
			},
			wantFrontendRules: map[route.Key]*config.FrontendRule{
				*route.NewRouteKey("user1", "db1"): {
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
			},
			wantBackendRules: map[route.Key]*config.BackendRule{
				*route.NewRouteKey("user1", "db1"): {
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
			},
			wantDefaultFR: &config.FrontendRule{
				Usr:         "default",
				DB:          "default",
				PoolDefault: true,
			},
			wantDefaultBR: &config.BackendRule{
				Usr:         "default",
				DB:          "default",
				PoolDefault: true,
			},
		},
		{
			name: "only frontend rules exist",
			frontendRules: []*config.FrontendRule{
				{
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
				{
					Usr:         "user2",
					DB:          "db2",
					PoolDefault: false,
				},
				{
					Usr:         "default",
					DB:          "default",
					PoolDefault: true,
				},
			},
			backendRules: []*config.BackendRule{},
			wantFrontendRules: map[route.Key]*config.FrontendRule{
				*route.NewRouteKey("user1", "db1"): {
					Usr:         "user1",
					DB:          "db1",
					PoolDefault: false,
				},
				*route.NewRouteKey("user2", "db2"): {
					Usr:         "user2",
					DB:          "db2",
					PoolDefault: false,
				},
			},
			wantBackendRules: map[route.Key]*config.BackendRule{},
			wantDefaultFR: &config.FrontendRule{
				Usr:         "default",
				DB:          "default",
				PoolDefault: true,
			},
			wantDefaultBR: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotFR, gotBR, gotDefaultFR, gotDefaultBR := parseRules(tt.frontendRules, tt.backendRules)

			assert.Equal(t, tt.wantFrontendRules, gotFR)
			assert.Equal(t, tt.wantBackendRules, gotBR)
			assert.Equal(t, tt.wantDefaultFR, gotDefaultFR)
			assert.Equal(t, tt.wantDefaultBR, gotDefaultBR)
		})
	}
}

func TestRulesMgrReload(t *testing.T) {
	t.Parallel()

	t.Run("replaces rules and propagates all default rule fields", func(t *testing.T) {
		t.Parallel()

		mgr := NewMgr(
			[]*config.FrontendRule{{Usr: "old_user", DB: "old_db"}},
			[]*config.BackendRule{{Usr: "old_user", DB: "old_db"}},
		)

		newAuthCfg := &config.AuthCfg{Method: config.AuthSCRAM, Password: "new"}
		newAuthMap := map[string]*config.AuthBackendCfg{
			"sh1": {Usr: "b_usr", Password: "b_pwd"},
		}
		newDefaultBackendAuth := &config.AuthBackendCfg{Usr: "def_b", Password: "def_p"}

		newExplicitFR := &config.FrontendRule{
			Usr:        "new_user",
			DB:         "new_db",
			SearchPath: "custom_schema",
			PoolMode:   config.PoolModeTransaction,
		}
		newDefaultFR := &config.FrontendRule{
			Usr:                   "default",
			DB:                    "default",
			SearchPath:            "public",
			AuthRule:              newAuthCfg,
			PoolMode:              config.PoolModeSession,
			PoolDiscard:           true,
			PoolRollback:          true,
			PoolPreparedStatement: true,
			PoolDefault:           true,
		}

		newExplicitBR := &config.BackendRule{
			Usr:             "new_user",
			DB:              "new_db",
			ConnectionLimit: 42,
		}
		newDefaultBR := &config.BackendRule{
			Usr:               "default",
			DB:                "default",
			AuthRules:         newAuthMap,
			DefaultAuthRule:   newDefaultBackendAuth,
			PoolDefault:       true,
			ConnectionLimit:   100,
			ConnectionRetries: 5,
			DisableJitter:     true,
			ConnectionTimeout: 2 * time.Second,
			ServerLifetime:    10 * time.Minute,
			KeepAlive:         30 * time.Second,
			TCPUserTimeout:    15 * time.Second,
		}

		mgr.Reload(
			[]*config.FrontendRule{newExplicitFR, newDefaultFR},
			[]*config.BackendRule{newExplicitBR, newDefaultBR},
		)

		gotFR, err := mgr.MatchKeyFrontend(*route.NewRouteKey("new_user", "new_db"))
		require.NoError(t, err)
		assert.Same(t, newExplicitFR, gotFR)

		gotDynamicFR, err := mgr.MatchKeyFrontend(*route.NewRouteKey("old_user", "old_db"))
		require.NoError(t, err)
		assert.Equal(t, &config.FrontendRule{
			DB:                    "old_db",
			Usr:                   "old_user",
			SearchPath:            "public",
			AuthRule:              newAuthCfg,
			PoolMode:              config.PoolModeSession,
			PoolDiscard:           true,
			PoolRollback:          true,
			PoolPreparedStatement: true,
			PoolDefault:           true,
		}, gotDynamicFR)

		gotBR, err := mgr.MatchKeyBackend(*route.NewRouteKey("new_user", "new_db"))
		require.NoError(t, err)
		assert.Same(t, newExplicitBR, gotBR)

		gotDynamicBR, err := mgr.MatchKeyBackend(*route.NewRouteKey("old_user", "old_db"))
		require.NoError(t, err)
		assert.Equal(t, &config.BackendRule{
			DB:                "old_db",
			Usr:               "old_user",
			AuthRules:         newAuthMap,
			DefaultAuthRule:   newDefaultBackendAuth,
			PoolDefault:       true,
			ConnectionLimit:   100,
			ConnectionRetries: 5,
			DisableJitter:     true,
			ConnectionTimeout: 2 * time.Second,
			ServerLifetime:    10 * time.Minute,
			KeepAlive:         30 * time.Second,
			TCPUserTimeout:    15 * time.Second,
		}, gotDynamicBR)
	})

	t.Run("clears previous rules and defaults when reloaded with nil or empty slices", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name   string
			frules []*config.FrontendRule
			brules []*config.BackendRule
		}{
			{name: "nil slices", frules: nil, brules: nil},
			{name: "empty slices", frules: []*config.FrontendRule{}, brules: []*config.BackendRule{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				mgr := NewMgr(
					[]*config.FrontendRule{
						{Usr: "user1", DB: "db1"},
						{Usr: "default", DB: "default", PoolDefault: true},
					},
					[]*config.BackendRule{
						{Usr: "user1", DB: "db1"},
						{Usr: "default", DB: "default", PoolDefault: true},
					},
				)

				mgr.Reload(tc.frules, tc.brules)

				gotFR, err := mgr.MatchKeyFrontend(*route.NewRouteKey("user1", "db1"))
				require.Error(t, err)
				assert.ErrorContains(t, err, "unconfigured in frontend rules")
				assert.Nil(t, gotFR)

				gotBR, err := mgr.MatchKeyBackend(*route.NewRouteKey("user1", "db1"))
				require.Error(t, err)
				assert.ErrorContains(t, err, "unconfigured in backend rules")
				assert.Nil(t, gotBR)
			})
		}
	})
}
