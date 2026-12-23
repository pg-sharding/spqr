package session

import (
	"fmt"
	"strings"

	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/tsa"
)

type BoolGUC interface {
	ShortName() string
	Get(sph SessionParamsHolder) bool
	Show(sph SessionParamsHolder) (string, error)
	Set(sph SessionParamsHolder, level string, val bool) error
	Reset()
}

type StrGUC interface {
	ShortName() string
	Get(sph SessionParamsHolder) string
	Show(sph SessionParamsHolder) (string, error)
	Set(sph SessionParamsHolder, level string, val string) error
	Reset()
}

type SessionParamsHolder interface {
	ResolveVirtualBoolParam(name string, defaultVal bool) bool
	ResolveVirtualStringParam(name string, defaultVal string) string

	RecordVirtualParam(level string, name string, val string)

	GetCatalogSeed() int
	SetSeed(int)

	GetTsa() tsa.TSA
	SetTsa(level string, value string)
	ResetTsa()

	FindBoolGUC(string) (BoolGUC, error)
	FindStrGUC(string) (StrGUC, error)

	Usr() string
	SetUsr(string)

	// Get current session distribution

	SetAutoDistribution(val string)
	AutoDistribution() string

	/* Only statement-level */
	SetDistribution(level string, val string)
	Distribution() string

	/* Check if we apply engine v2 routing for query */
	SetEnhancedMultiShardProcessing(level string, val bool)
	EnhancedMultiShardProcessing() bool

	/* Distributed transactions */

	/* route hint always tx-block-level */
	SetCommitStrategy(value string)
	CommitStrategy() string

	/* Helpers for query binding */

	BindParams() [][]byte
	SetBindParams([][]byte)

	BindParamFormatCodes() []int16
	SetParamFormatCodes([]int16)

	/* These are non-guc */
	SetNextGID(string)
	NextGID() string

	Params() map[string]string
	SetParam(name, value string, isLocal bool)
	StartTx()
	ResetAll()
	Rollback()
	Savepoint(name string)
	CleanupStatementSet()
	ResetParam(name string)
	RollbackToSP(name string)
	CommitActiveSet()

	SetStartupParams(map[string]string)
}

const (
	VirtualParamLevelLocal     = "local"
	VirtualParamLevelStatement = "statement"
	VirtualParamLevelTxBlock   = "txBlock"
)

//revive:disable:var-naming
const (
	SPQR_DISTRIBUTION            = "__spqr__distribution"
	SPQR_DISTRIBUTED_RELATION    = "__spqr__distributed_relation"
	SPQR_DEFAULT_ROUTE_BEHAVIOUR = "__spqr__default_route_behaviour"
	SPQR_AUTO_DISTRIBUTION       = "__spqr__auto_distribution"
	SPQR_DISTRIBUTION_KEY        = "__spqr__distribution_key"
	SPQR_SHARDING_KEY            = "__spqr__sharding_key"
	SPQR_PREFERRED_ENGINE        = "__spqr__preferred_engine"
	SPQR_COMMIT_STRATEGY         = "__spqr__commit_strategy"
	SPQR_TARGET_SESSION_ATTRS    = "__spqr__target_session_attrs"
	SPQR_EXECUTE_ON              = "__spqr__execute_on"
	SPQR_EXECUTE_HOST_FILTER     = "__spqr__execute_host_filter"

	/* backward compatibility */
	SPQR_TARGET_SESSION_ATTRS_ALIAS   = "target_session_attrs"
	SPQR_TARGET_SESSION_ATTRS_ALIAS_2 = "target-session-attrs"

	/* Boolean */
	SPQR_SCATTER_QUERY   = "__spqr__scatter_query"
	SPQR_REPLY_NOTICE    = "__spqr__reply_notice"
	SPQR_MAINTAIN_PARAMS = "__spqr__maintain_params"
	SPQR_ENGINE_V2       = "__spqr__engine_v2"
	SPQR_AUTONOMOUS_TX   = "__spqr__autonomous_tx"

	/* XXX: should we ever disallow? */
	SPQR_ALLOW_SPLIT_UPDATE   = "__spqr__allow_split_update"
	SPQR_ALLOW_POSTPROCESSING = "__spqr__allow_postprocessing"

	SPQR_LINEARIZE_DISPATCH      = "__spqr__linearize_dispatch"
	SPQR_PARALLEL_XACT_LOCK      = "__spqr__parallel_xact_lock"
	SPQR_ALLOW_AUTOPROTECT_2PC   = "__spqr__allow_autoprotect_2pc"
	SPQR_ALLOW_FLUX_ACCESS       = "__spqr__flux_access"
	SPQR_SESSION_CONNECTIONS_PIN = "__spqr__session_connections_pin"
	SPQR_EAGER_CLEANUP_2PC       = "__spqr__eager_cleanup_2pc"

	SPQR_ADVISORY_LOCK_BEHAVIOUR = "__spqr__advisory_lock_behaviour"

	SPQR_NOTICE_MESSAGE_FORMAT = "__spqr__notice_message_format"

	/* Special case for default_transaction_read_only */

	PG_DEFAULT_TRANSACTION_READ_ONLY = "default_transaction_read_only"
)

//revive:enable:var-naming

// HintType indicates whether a hint accepts a boolean or string value.
type HintType int

const (
	HintTypeBoolean HintType = iota
	HintTypeString
)

// hintRegistry lists supported SPQR hints and their value types.
var hintRegistry = map[string]HintType{
	SPQR_ALLOW_SPLIT_UPDATE:           HintTypeBoolean,
	SPQR_ALLOW_POSTPROCESSING:         HintTypeBoolean,
	SPQR_LINEARIZE_DISPATCH:           HintTypeBoolean,
	SPQR_PARALLEL_XACT_LOCK:           HintTypeBoolean,
	SPQR_ALLOW_AUTOPROTECT_2PC:        HintTypeBoolean,
	SPQR_ALLOW_FLUX_ACCESS:            HintTypeBoolean,
	SPQR_SESSION_CONNECTIONS_PIN:      HintTypeBoolean,
	SPQR_REPLY_NOTICE:                 HintTypeBoolean,
	SPQR_MAINTAIN_PARAMS:              HintTypeBoolean,
	SPQR_EAGER_CLEANUP_2PC:            HintTypeBoolean,
	SPQR_SCATTER_QUERY:                HintTypeBoolean,
	SPQR_AUTONOMOUS_TX:                HintTypeBoolean,
	SPQR_ENGINE_V2:                    HintTypeBoolean,
	SPQR_DISTRIBUTION:                 HintTypeString,
	SPQR_DISTRIBUTED_RELATION:         HintTypeString,
	SPQR_DEFAULT_ROUTE_BEHAVIOUR:      HintTypeString,
	SPQR_AUTO_DISTRIBUTION:            HintTypeString,
	SPQR_DISTRIBUTION_KEY:             HintTypeString,
	SPQR_SHARDING_KEY:                 HintTypeString,
	SPQR_PREFERRED_ENGINE:             HintTypeString,
	SPQR_COMMIT_STRATEGY:              HintTypeString,
	SPQR_TARGET_SESSION_ATTRS:         HintTypeString,
	SPQR_EXECUTE_ON:                   HintTypeString,
	SPQR_EXECUTE_HOST_FILTER:          HintTypeString,
	SPQR_TARGET_SESSION_ATTRS_ALIAS:   HintTypeString,
	SPQR_TARGET_SESSION_ATTRS_ALIAS_2: HintTypeString,
	SPQR_ADVISORY_LOCK_BEHAVIOUR:      HintTypeString,
	SPQR_NOTICE_MESSAGE_FORMAT:        HintTypeString,
}

// IsKnownSPQRHint reports whether the hint is registered.
func IsKnownSPQRHint(name string) bool {
	_, ok := hintRegistry[name]
	return ok
}

func ApplyAutoConfGUC(name, val string) error {
	if ParamIsBoolean(name) {
		guc, err := FindBoolGUC(name)
		if err != nil {
			return err
		}
		v, err := ParseBoolGUCValue(val)
		if err != nil {
			return err
		}
		guc.SetBoolBootValue(v)
		return nil
	}
	if ParamIsString(name) {
		guc, err := FindStrGUC(name)
		if err != nil {
			return err
		}
		guc.SetStrBootValue(val)
		return nil
	}
	return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "unknown GUC: %s", name)
}

func ValidateAutoConfGUC(name, val string) error {
	if ParamIsBoolean(name) {
		if _, err := FindBoolGUC(name); err != nil {
			return err
		}
		_, err := ParseBoolGUCValue(val)
		return err
	}
	if ParamIsString(name) {
		_, err := FindStrGUC(name)
		return err
	}
	return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST, "unknown GUC: %s", name)
}

func ParamIsBoolean(n string) bool {
	paramType, ok := hintRegistry[n]
	return ok && paramType == HintTypeBoolean && n != SPQR_ENGINE_V2
}

func ParamIsString(n string) bool {
	paramType, ok := hintRegistry[n]
	return ok && paramType == HintTypeString &&
		n != SPQR_DISTRIBUTION && n != SPQR_AUTO_DISTRIBUTION && n != SPQR_COMMIT_STRATEGY
}

func ParseBoolGUCValue(val string) (bool, error) {
	switch strings.ToLower(val) {
	case "true", "ok", "on":
		return true, nil
	case "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("malformed value for GUC: %v", val)
	}
}
