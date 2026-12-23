package config

import (
	"fmt"
	"sync/atomic"
)

var cfgRoles atomic.Pointer[Roles]

func init() {
	cfgRoles.Store(&Roles{})
}

type Roles struct {
	TableGroups []TableGroup `json:"table_groups" toml:"table_groups" yaml:"table_groups"`
}

var _ Config = &Roles{}

func (r *Roles) ApplyDefaults() {

}

func (r *Roles) PostProcess() error {
	return nil
}

type TableGroup struct {
	ID string `json:"id" toml:"id" yaml:"id"`
	// TODO support specific tables and table prefixes
	// Tables []string `json:"tables" toml:"tables" yaml:"tables"`
	Readers []string `json:"readers" toml:"readers" yaml:"readers"`
	Writers []string `json:"writers" toml:"writers" yaml:"writers"`
	Admins  []string `json:"admins" toml:"admins" yaml:"admins"`
}

func LoadRouterRolesCfg() error {
	return loadDependentRegistered(&cfgRouter, &cfgRoles, func(c *Router) (*Roles, error) {
		return readRolesConfig(c.EnableRoleSystem, c.RolesFile)
	})
}

func LoadCoordinatorRolesCfg() error {
	return loadDependentRegistered(&cfgCoordinator, &cfgRoles, func(c *Coordinator) (*Roles, error) {
		return readRolesConfig(c.EnableRoleSystem, c.RolesFile)
	})
}

func readRolesConfig(enabled bool, path string) (*Roles, error) {
	roles := new(Roles)
	if !enabled {
		return roles, nil
	}
	if path == "" {
		return nil, fmt.Errorf("role system enabled but roles_file is empty")
	}
	if err := readConfig(path, roles); err != nil {
		return nil, fmt.Errorf("load roles file %q: %w", path, err)
	}
	return roles, nil
}

// RolesConfig returns a pointer to the ACLs configuration.
//
// Returns:
//   - *Roles: a pointer to the Roles configuration.
func RolesConfig() *Roles {
	return cfgRoles.Load()
}
