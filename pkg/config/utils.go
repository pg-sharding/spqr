package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/BurntSushi/toml"
	"gopkg.in/yaml.v2"
)

type loadedConfig struct {
	current         func() Config
	reload          func() (Config, error)
	reloadDependent func(map[any]Config) (Config, error)
	store           func(Config)
}

var (
	loadedConfigs = make(map[any]loadedConfig) // keyed by the destination *atomic.Pointer[T]
	mu            sync.RWMutex
)

type Config interface {
	ApplyDefaults()
	PostProcess() error
}

// cfg must be pointer
func initConfig(file *os.File, configPath string, cfg any) error {
	data, err := io.ReadAll(file)
	if err != nil {
		return err
	}

	routerCfg, ok := cfg.(*Router)
	if !ok {
		return decodeConfig(data, configPath, cfg)
	}

	return initRouterConfig(data, configPath, routerCfg, make(map[string]struct{}))
}

func initRouterConfig(data []byte, configPath string, cfg *Router, seen map[string]struct{}) error {
	absPath, err := filepath.Abs(configPath)
	if err != nil {
		return err
	}
	if _, ok := seen[absPath]; ok {
		return fmt.Errorf("config include cycle at %q", configPath)
	}
	seen[absPath] = struct{}{}
	defer delete(seen, absPath)

	var header struct {
		Include []string `toml:"include" yaml:"include" json:"include"`
	}
	if err := decodeConfig(data, configPath, &header); err != nil {
		return err
	}

	for _, include := range header.Include {
		includePath := include
		if !filepath.IsAbs(includePath) {
			includePath = filepath.Join(filepath.Dir(configPath), includePath)
		}
		includedData, err := os.ReadFile(includePath)
		if err != nil {
			return fmt.Errorf("read included config %q: %w", includePath, err)
		}
		if err := initRouterConfig(includedData, includePath, cfg, seen); err != nil {
			return fmt.Errorf("load included config %q: %w", includePath, err)
		}
	}

	return decodeConfig(data, configPath, cfg)
}

func decodeConfig(data []byte, configPath string, cfg any) error {
	reader := bytes.NewReader(data)
	if strings.HasSuffix(configPath, ".toml") {
		_, err := toml.NewDecoder(reader).Decode(cfg)
		return err
	}
	if strings.HasSuffix(configPath, ".yaml") {
		return yaml.NewDecoder(reader).Decode(cfg)
	}
	if strings.HasSuffix(configPath, ".json") {
		return json.NewDecoder(reader).Decode(cfg)
	}
	return fmt.Errorf("unknown config format type: %s. Use .toml, .yaml or .json suffix in filename", configPath)
}

func ParseCfg(cfgPath string, cfg any) error {
	file, err := os.Open(cfgPath)
	if err != nil {
		return err
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			log.Printf("failed to close config file: %v", err)
		}
	}(file)

	return initConfig(file, cfgPath, cfg)
}

func readConfig(path string, cfg Config) error {
	cfg.ApplyDefaults()
	if err := ParseCfg(path, cfg); err != nil {
		return err
	}
	return cfg.PostProcess()
}

func LoadConfig(path string, cfg Config) (string, error) {
	if err := readConfig(path, cfg); err != nil {
		return "", err
	}
	configBytes, err := MarshalRedactedJSONIndent(cfg, "", "  ")
	return string(configBytes), err
}

type configPointer[T any] interface {
	*T
	Config
}

func loadRegistered[T any, P configPointer[T]](path string, dst *atomic.Pointer[T], onReread func(prev, next *T) error) (string, error) {
	read := func(prev, next *T) error {
		if err := readConfig(path, P(next)); err != nil {
			return err
		}
		if onReread != nil {
			return onReread(prev, next)
		}
		return nil
	}

	cfg := new(T)
	if err := read(nil, cfg); err != nil {
		return "", err
	}

	configBytes, err := MarshalRedactedJSONIndent(P(cfg), "", "  ")
	if err != nil {
		return "", err
	}

	mu.Lock()
	defer mu.Unlock()
	dst.Store(cfg)
	loadedConfigs[dst] = loadedConfig{
		current: func() Config { return P(dst.Load()) },
		store:   func(c Config) { dst.Store(c.(P)) },
		reload: func() (Config, error) {
			next := new(T)
			if err := read(dst.Load(), next); err != nil {
				return nil, fmt.Errorf("reload %s: %w", path, err)
			}
			return P(next), nil
		},
	}
	return string(configBytes), nil
}

func loadDependentRegistered[S any, SP configPointer[S], T any, TP configPointer[T]](
	src *atomic.Pointer[S], dst *atomic.Pointer[T], read func(*S) (*T, error),
) error {
	mu.Lock()
	defer mu.Unlock()
	if loadedConfigs[src].reload == nil || any(src) == any(dst) {
		return fmt.Errorf("dependent config requires a distinct registered main config")
	}
	cfg, err := read(src.Load())
	if err != nil {
		return err
	}
	dst.Store(cfg)
	loadedConfigs[dst] = loadedConfig{
		current: func() Config { return TP(dst.Load()) },
		store:   func(c Config) { dst.Store(c.(TP)) },
		reloadDependent: func(pending map[any]Config) (Config, error) {
			next, err := read(pending[src].(SP))
			if err != nil {
				return nil, err
			}
			return TP(next), nil
		},
	}
	return nil
}

func RereadAllConfigs() error {
	mu.Lock()
	defer mu.Unlock()
	pending, err := stageConfigs()
	if err != nil {
		return err
	}
	for dst, cfg := range pending {
		loadedConfigs[dst].store(cfg)
	}
	return nil
}

func stageConfigs() (map[any]Config, error) {
	pending := make(map[any]Config, len(loadedConfigs))
	for dst, entry := range loadedConfigs {
		if entry.reload == nil {
			continue
		}
		cfg, err := entry.reload()
		if err != nil {
			return nil, err
		}
		pending[dst] = cfg
	}
	for dst, entry := range loadedConfigs {
		if entry.reloadDependent == nil {
			continue
		}
		cfg, err := entry.reloadDependent(pending)
		if err != nil {
			return nil, err
		}
		pending[dst] = cfg
	}
	return pending, nil
}

func ConfigChanges() ([]ConfigFieldState, error) {
	mu.RLock()
	defer mu.RUnlock()
	pending, err := stageConfigs()
	if err != nil {
		return nil, err
	}
	changes := make([]ConfigFieldState, 0)
	for dst, c := range pending {
		cfgChanges, err := CompareConfigs(loadedConfigs[dst].current(), c)
		if err != nil {
			return nil, err
		}

		changes = append(changes, cfgChanges...)
	}

	return changes, nil
}

type ConfigFieldState struct {
	FieldName  string
	FieldValue string
	Applied    bool
}

func CompareConfigs(cfg1 any, cfg2 any) ([]ConfigFieldState, error) {
	t1 := reflect.TypeOf(cfg1)
	t2 := reflect.TypeOf(cfg2)

	if t1 != t2 {
		return nil, fmt.Errorf("configs have different types")
	}

	v1 := reflect.ValueOf(cfg1)
	v2 := reflect.ValueOf(cfg2)

	if v1.Kind() == reflect.Pointer {
		if v1.IsNil() {
			v1 = reflect.New(t1.Elem())
		}
		if v2.IsNil() {
			v2 = reflect.New(t1.Elem())
		}

		v1 = v1.Elem()
		v2 = v2.Elem()

		t1 = v1.Type()
	}

	if t1.Kind() != reflect.Struct {
		return nil, fmt.Errorf("config must be a struct")
	}

	state := make([]ConfigFieldState, 0)

	var compareValues func(prefix string, f1, f2 reflect.Value)

	compareValues = func(prefix string, f1, f2 reflect.Value) {
		if f1.Kind() == reflect.Pointer {
			if f1.IsNil() && f2.IsNil() {
				return
			}

			if !f1.IsNil() && f2.IsNil() {
				state = append(state, ConfigFieldState{
					FieldName:  prefix,
					FieldValue: "NULL",
					Applied:    false,
				})

				return
			}

			if f1.IsNil() {
				f1 = reflect.New(f1.Type().Elem())
			}

			f1 = f1.Elem()
			f2 = f2.Elem()
		}

		switch f1.Kind() {
		case reflect.Map:
			seen := map[any]struct{}{}

			for _, k := range f1.MapKeys() {
				seen[k.Interface()] = struct{}{}
			}
			for _, k := range f2.MapKeys() {
				seen[k.Interface()] = struct{}{}
			}

			for k := range seen {
				keyVal := reflect.ValueOf(k)

				v1Val := f1.MapIndex(keyVal)
				v2Val := f2.MapIndex(keyVal)

				path := fmt.Sprintf("%s.%v", prefix, k)

				if !v1Val.IsValid() {
					state = append(state, ConfigFieldState{
						FieldName:  path,
						FieldValue: "present",
						Applied:    false,
					})
					continue
				}
				if !v2Val.IsValid() {
					state = append(state, ConfigFieldState{
						FieldName:  path,
						FieldValue: "absent",
						Applied:    false,
					})
					continue
				}

				compareValues(path, v1Val, v2Val)
			}
		case reflect.Struct:
			t := f1.Type()
			for i := 0; i < f1.NumField(); i++ {
				if !t.Field(i).IsExported() {
					continue
				}

				fieldName := t.Field(i).Name
				fieldNameWithPrefix := fmt.Sprintf("%s.%s", prefix, fieldName)

				compareValues(fieldNameWithPrefix, f1.Field(i), f2.Field(i))
			}
		case reflect.Slice:
			for i := 0; i < min(f1.Len(), f2.Len()); i++ {
				pref := fmt.Sprintf("%s.%d", prefix, i)
				compareValues(pref, f1.Index(i), f2.Index(i))
			}
			for i := f1.Len(); i < f2.Len(); i++ {
				fieldName := fmt.Sprintf("%s.%d", prefix, i)
				state = append(state, ConfigFieldState{
					FieldName:  fieldName,
					FieldValue: "present",
					Applied:    false,
				})
			}
			for i := f2.Len(); i < f1.Len(); i++ {
				fieldName := fmt.Sprintf("%s.%d", prefix, i)
				state = append(state, ConfigFieldState{
					FieldName:  fieldName,
					FieldValue: "absent",
					Applied:    false,
				})
			}
		default:
			applied := reflect.DeepEqual(f1.Interface(), f2.Interface())
			state = append(state, ConfigFieldState{
				FieldName:  prefix,
				FieldValue: fmt.Sprintf("%v", f2.Interface()),
				Applied:    applied,
			})
		}
	}

	compareValues("", v1, v2)

	return state, nil
}
