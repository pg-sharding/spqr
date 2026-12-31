package session

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/tsa"
)

type ParamVisibility interface {
	Commit()
	Set(entry ParamEntry)
	RollbackTo(txCnt int)
	Reset(txCnt int, defaultValue *string)

	CleanupStatementSet()
}

type ParamAction int

const (
	ParamActionSet = iota
	ParamActionReset
)

type ParamEntry struct {
	Tx    int
	Value string

	Action ParamAction

	// simple
	IsLocal bool

	// virtual
	Levels map[string]string
}

type BoolGUCimpl struct {
	n         string
	shortName string
	initBoot  func() bool
	bootVal   bool
	show      func(sph SessionParamsHolder) (string, error)
	assign    func(sph SessionParamsHolder, level string, val bool) error
}

func (guc *BoolGUCimpl) Set(cl SessionParamsHolder, level string, val bool) error {
	if guc.assign != nil {
		return guc.assign(cl, level, val)
	}
	if val {
		cl.RecordVirtualParam(level, guc.n, "ok")
	} else {
		cl.RecordVirtualParam(level, guc.n, "no")
	}
	return nil
}

func (guc *BoolGUCimpl) ShortName() string {
	return guc.shortName
}

func (guc *BoolGUCimpl) Reset() {

}

func (guc *BoolGUCimpl) Get(cl SessionParamsHolder) bool {
	return cl.ResolveVirtualBoolParam(guc.n, guc.bootVal)
}

func (guc *BoolGUCimpl) Show(cl SessionParamsHolder) (string, error) {
	if guc.show != nil {
		return guc.show(cl)
	}
	if guc.Get(cl) {
		return "true", nil
	}
	return "false", nil
}

func (guc *BoolGUCimpl) InitBoot() {
	guc.bootVal = guc.initBoot()
}

func (guc *BoolGUCimpl) SetBoolBootValue(val bool) {
	guc.bootVal = val
}

type StrGUCimpl struct {
	n         string
	shortName string
	initBoot  func() string
	bootVal   string
	assign    func(sph SessionParamsHolder, level string, val string) error
	show      func(sph SessionParamsHolder) (string, error)
}

func (guc *StrGUCimpl) Set(cl SessionParamsHolder, level string, val string) error {
	if guc.assign != nil {
		return guc.assign(cl, level, val)
	}
	cl.RecordVirtualParam(level, guc.n, val)
	return nil
}

func (guc *StrGUCimpl) ShortName() string {
	return guc.shortName
}

func (guc *StrGUCimpl) Reset() {

}

func (guc *StrGUCimpl) Get(cl SessionParamsHolder) string {
	return cl.ResolveVirtualStringParam(guc.n, guc.bootVal)
}

func (guc *StrGUCimpl) Show(cl SessionParamsHolder) (string, error) {
	if guc.show != nil {
		return guc.show(cl)
	}
	return guc.Get(cl), nil
}

func (guc *StrGUCimpl) InitBoot() {
	guc.bootVal = guc.initBoot()
}

func (guc *StrGUCimpl) SetStrBootValue(val string) {
	guc.bootVal = val
}

func (lhs ParamEntry) EqualIgnoringValue(rhs ParamEntry) bool {
	return lhs.Tx == rhs.Tx && lhs.IsLocal == rhs.IsLocal
}

type SimpleSessionParamHandler struct {
	params map[string]ParamVisibility

	activeParamSet map[string]string

	seed int

	startupParameters map[string]string

	savepointTxCounter map[string]int

	txCnt int

	/* target-session-attrs */
	defaultTsa            string
	defaultCommitStrategy string

	usr string

	bindParams [][]byte

	paramCodes []int16

	nextGID string
}

// GetCatalogSeed implements [SessionParamsHolder].
func (cl *SimpleSessionParamHandler) GetCatalogSeed() int {
	return cl.seed
}

// SetSeed implements [SessionParamsHolder].
func (cl *SimpleSessionParamHandler) SetSeed(s int) {
	cl.seed = s
}

// NextGID implements [SessionParamsHolder].
func (cl *SimpleSessionParamHandler) NextGID() string {
	val := cl.nextGID
	cl.nextGID = ""
	return val
}

// SetNextGID implements [SessionParamsHolder].
func (cl *SimpleSessionParamHandler) SetNextGID(gid string) {
	cl.nextGID = gid
}

func (cl *SimpleSessionParamHandler) ResolveVirtualBoolParam(name string, defaultVal bool) bool {
	v, ok := cl.activeParamSet[name]
	if ok {
		return v == "ok"
	}
	return defaultVal
}

func (cl *SimpleSessionParamHandler) RecordVirtualParam(level string, name string, val string) {
	cl.getParamVisibility(name, true).Set(ParamEntry{
		Tx: cl.txCnt,
		Levels: map[string]string{
			level: val,
		},
	})
}

func (cl *SimpleSessionParamHandler) ResolveVirtualStringParam(name string, defaultVal string) string {
	v, ok := cl.activeParamSet[name]
	if ok {
		return v
	}
	return defaultVal
}

// Usr implements SessionParamsHolder.
func (cl *SimpleSessionParamHandler) Usr() string {
	return cl.usr
}

// SetUsr implements SessionParamsHolder.
func (cl *SimpleSessionParamHandler) SetUsr(u string) {
	cl.usr = u
}

// SetDistribution implements RouterClient.
func (cl *SimpleSessionParamHandler) SetDistribution(level string, val string) {
	cl.RecordVirtualParam(level, SPQR_DISTRIBUTION, val)
}

// Distribution implements RouterClient.
func (cl *SimpleSessionParamHandler) Distribution() string {
	return cl.ResolveVirtualStringParam(SPQR_DISTRIBUTION, "")
}

// SetCommitStrategy implements RouterClient.
func (cl *SimpleSessionParamHandler) SetEnhancedMultiShardProcessing(level string, val bool) {
	if val {
		cl.RecordVirtualParam(level, SPQR_ENGINE_V2, "ok")
	} else {
		cl.RecordVirtualParam(level, SPQR_ENGINE_V2, "no")
	}
}

// ExecuteOn implements RouterClient.
func (cl *SimpleSessionParamHandler) EnhancedMultiShardProcessing() bool {
	return cl.ResolveVirtualBoolParam(SPQR_ENGINE_V2, config.RouterConfig().Qr.EnhancedMultiShardProcessing)
}

func (cl *SimpleSessionParamHandler) SetCommitStrategy(val string) {
	cl.RecordVirtualParam(VirtualParamLevelTxBlock, SPQR_COMMIT_STRATEGY, val)
}

func (cl *SimpleSessionParamHandler) CommitStrategy() string {
	return cl.ResolveVirtualStringParam(SPQR_COMMIT_STRATEGY, cl.defaultCommitStrategy)
}

// SetAutoDistribution implements RouterClient.
func (cl *SimpleSessionParamHandler) SetAutoDistribution(val string) {
	cl.RecordVirtualParam(VirtualParamLevelStatement, SPQR_AUTO_DISTRIBUTION, val)
}

// AutoDistribution implements RouterClient.
func (cl *SimpleSessionParamHandler) AutoDistribution() string {
	return cl.ResolveVirtualStringParam(SPQR_AUTO_DISTRIBUTION, "")
}

// BindParamFormatCodes implements RouterClient.
func (cl *SimpleSessionParamHandler) BindParamFormatCodes() []int16 {
	return cl.paramCodes
}

// SetParamFormatCodes implements RouterClient.
func (cl *SimpleSessionParamHandler) SetParamFormatCodes(paramCodes []int16) {
	cl.paramCodes = paramCodes
}

// BindParams implements RouterClient.
func (cl *SimpleSessionParamHandler) BindParams() [][]byte {
	return cl.bindParams
}

// SetBindParams implements RouterClient.
func (cl *SimpleSessionParamHandler) SetBindParams(p [][]byte) {
	cl.bindParams = p
}

func (cl *SimpleSessionParamHandler) GetTsa() tsa.TSA {
	return tsa.TSA(cl.ResolveVirtualStringParam(SPQR_TARGET_SESSION_ATTRS, cl.defaultTsa))
}

func (cl *SimpleSessionParamHandler) SetTsa(level string, s string) {
	if guc, err := FindStrGUC(SPQR_TARGET_SESSION_ATTRS); err == nil {
		_ = guc.Set(cl, level, s)
	}
}

func (cl *SimpleSessionParamHandler) ResetTsa() {
	cl.SetTsa(VirtualParamLevelTxBlock, cl.defaultTsa)
}

/* TX management */

func (cl *SimpleSessionParamHandler) CommitActiveSet() {
	cl.savepointTxCounter = map[string]int{}

	for _, vis := range cl.params {
		vis.Commit()
	}

	cl.txCnt = 0
}

func (cl *SimpleSessionParamHandler) Params() map[string]string {
	return cl.activeParamSet
}

func (cl *SimpleSessionParamHandler) SetParam(name, value string, isLocal bool) {
	spqrlog.Zero.Debug().
		Str("name", name).
		Str("value", value).
		Msg("client param")
	if name == "options" {
		i := 0
		j := 0
		for i < len(value) {
			if value[i] == ' ' {
				i++
				continue
			}
			if value[i] == '-' {
				if i+2 == len(value) || value[i+1] != 'c' {
					// bad
					return
				}
			}
			i += 3
			j = i

			opname := ""
			opvalue := ""

			for j < len(value) {
				if value[j] == '=' {
					j++
					break
				}
				opname += string(value[j])
				j++
			}

			for j < len(value) {
				if value[j] == ' ' {
					break
				}
				opvalue += string(value[j])
				j++
			}

			if len(opname) == 0 || len(opvalue) == 0 {
				// bad
				return
			}
			i = j + 1

			spqrlog.Zero.Debug().
				Str("opname", opname).
				Str("opvalue", opvalue).
				Msg("parsed pgoption param")
			cl.getParamVisibility(opname, false).Set(ParamEntry{
				Tx:      cl.txCnt,
				Value:   opvalue,
				IsLocal: isLocal,
				Levels:  map[string]string{},
			})
		}

	} else {
		cl.getParamVisibility(name, false).Set(ParamEntry{
			Tx:      cl.txCnt,
			Value:   value,
			IsLocal: isLocal,
			Levels:  map[string]string{},
		})
	}
}

func (cl *SimpleSessionParamHandler) ResetAll() {
	for param := range cl.params {
		cl.ResetParam(param)
	}
	for k := range cl.startupParameters {
		cl.ResetParam(k)
	}
}

func (cl *SimpleSessionParamHandler) RollbackToSP(name string) {
	targetTxCnt := cl.savepointTxCounter[name]

	for _, vis := range cl.params {
		vis.RollbackTo(targetTxCnt)
	}

	cl.txCnt = targetTxCnt + 1
}

func (cl *SimpleSessionParamHandler) ResetParam(name string) {
	if vis, ok := cl.params[name]; ok {
		var defaultValue *string
		if v, ok := cl.startupParameters[name]; ok {
			defaultValue = &v
		}
		vis.Reset(cl.txCnt, defaultValue)
	}

	spqrlog.Zero.Debug().
		Interface("activeParamSet", cl.activeParamSet).
		Msg("activeParamSet are now")
}

func (cl *SimpleSessionParamHandler) StartTx() {
	cl.savepointTxCounter = map[string]int{}
	cl.txCnt = 1
}

func (cl *SimpleSessionParamHandler) CleanupStatementSet() {
	for _, vis := range cl.params {
		vis.CleanupStatementSet()
	}
}

func (cl *SimpleSessionParamHandler) Savepoint(name string) {
	cl.savepointTxCounter[name] = cl.txCnt
	cl.txCnt++
}

func (cl *SimpleSessionParamHandler) Rollback() {
	cl.savepointTxCounter = map[string]int{}

	for _, vis := range cl.params {
		vis.RollbackTo(0)
	}

	cl.txCnt = 0
}

func (cl *SimpleSessionParamHandler) SetStartupParams(m map[string]string) {
	cl.startupParameters = m
}

func (cl *SimpleSessionParamHandler) getParamVisibility(name string, isVirtual bool) ParamVisibility {
	if h, ok := cl.params[name]; ok {
		return h
	} else {
		var h ParamVisibility
		if isVirtual {
			h = &VirtualParamVisibility{globalMap: cl.activeParamSet, name: name}
		} else {
			h = &SimpleParamVisibility{globalMap: cl.activeParamSet, name: name}
		}
		cl.params[name] = h
		return h
	}
}

var BoolGUCs = []*BoolGUCimpl{
	{
		n:         SPQR_ALLOW_SPLIT_UPDATE,
		shortName: "allow split update",
		initBoot: func() bool {
			return config.RouterConfig().Qr.AllowSplitUpdate
		},
	},
	{
		n:         SPQR_ALLOW_POSTPROCESSING,
		shortName: "allow postprocessing",
		initBoot: func() bool {
			return config.RouterConfig().Qr.AllowPostProcessing
		},
	},
	{
		n:         SPQR_LINEARIZE_DISPATCH,
		shortName: "linearize dispatch",
		initBoot: func() bool {
			return false
		},
	},
	{
		n:         SPQR_PARTIAL_DELINEARIZE_DISPATCH,
		shortName: "allow partial dispatch de-linearize",
		initBoot: func() bool {
			return config.RouterConfig().Qr.ExperimentalPartialDeLinearize
		},
	},
	{
		n:         SPQR_ALLOW_AUTOPROTECT_2PC,
		shortName: "Allow auto protect 2pc",
		initBoot: func() bool {
			return config.RouterConfig().AllowAutoprotectTwoPhase
		},
	},
	{
		n:         SPQR_ALLOW_FLUX_ACCESS,
		shortName: "flux data access",
		initBoot: func() bool {
			return config.RouterConfig().Qr.AllowFluxChunkAccess
		},
	},

	{
		n:         SPQR_SESSION_CONNECTIONS_PIN,
		shortName: "Session connections pinned",
		initBoot: func() bool {
			return config.RouterConfig().SessionConnectionsPin
		},
		assign: func(sph SessionParamsHolder, level string, val bool) error {
			if val && config.RouterConfig().ForceConnectionCleanup {
				return spqrerror.Newf(spqrerror.SPQR_INVALID_REQUEST,
					"cannot enable %s while force_connection_cleanup is enabled", SPQR_SESSION_CONNECTIONS_PIN)
			}
			value := "no"
			if val {
				value = "ok"
			}
			sph.RecordVirtualParam(level, SPQR_SESSION_CONNECTIONS_PIN, value)
			return nil
		},
	},
	{
		n:         SPQR_REPLY_NOTICE,
		shortName: "show notice messages",
		initBoot: func() bool {
			return false
		},
	},
	{
		n:         SPQR_MAINTAIN_PARAMS,
		shortName: "maintain params",
		initBoot: func() bool {
			return config.RouterConfig().MaintainParams
		},
	},
	{
		n:         SPQR_EAGER_CLEANUP_2PC,
		shortName: "eager cleanup 2pc",
		initBoot: func() bool {
			return config.RouterConfig().EagerCleanup2PC
		},
	},
	{
		n:         SPQR_SCATTER_QUERY,
		shortName: "scatter query",
		initBoot: func() bool {
			return false
		},
		show: func(_ SessionParamsHolder) (string, error) {
			return "", spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "parameter \"%s\" isn't user accessible",
				SPQR_SCATTER_QUERY)
		},
		assign: func(sph SessionParamsHolder, _ string, val bool) error {
			if val {
				sph.RecordVirtualParam(VirtualParamLevelStatement, SPQR_SCATTER_QUERY, "ok")
			} else {
				sph.RecordVirtualParam(VirtualParamLevelStatement, SPQR_SCATTER_QUERY, "no")
			}
			return nil
		},
	},
	{
		n:         SPQR_AUTONOMOUS_TX,
		shortName: "autonomous transactions",
		initBoot:  func() bool { return false },
	},
}

func ParseShardingKeyRef(value string) (int, error) {
	number, ok := strings.CutPrefix(value, "$")
	if !ok {
		return 0, nil
	}
	if n, err := strconv.ParseUint(number, 10, 16); err == nil && n > 0 {
		return int(n), nil
	}
	return 0, spqrerror.Newf(spqrerror.SPQR_VALUE_ERROR,
		"invalid value %q for %s: expected a parameter reference such as $1", value, SPQR_SHARDING_KEY)
}

var StrGUCs = []*StrGUCimpl{
	{
		n:         SPQR_ADVISORY_LOCK_BEHAVIOUR,
		shortName: "advisory lock behaviour",
		initBoot: func() string {
			return string(config.RouterConfig().Qr.AdvisoryLockBehaviour)
		},
	},
	{
		n:         SPQR_DEFAULT_ROUTE_BEHAVIOUR,
		shortName: "default route behaviour",
		initBoot: func() string {
			return string(config.RouterConfig().Qr.DefaultRouteBehaviour)
		},
	},
	{
		n:         SPQR_PREFERRED_ENGINE,
		shortName: "preferred engine",
		initBoot: func() string {
			return ""
		},
	},
	{
		n:         SPQR_EXECUTE_ON,
		shortName: "execute on",
		initBoot: func() string {
			return ""
		},
		assign: func(sph SessionParamsHolder, level string, val string) error {
			if val != "" {
				if _, err := topology.TopMgr.ShardById(val); err != nil {
					return spqrerror.Newf(spqrerror.SPQR_OBJECT_NOT_EXIST, "shard %s does not exist", val)
				}
			}
			sph.RecordVirtualParam(level, SPQR_EXECUTE_ON, val)
			return nil
		},
	},
	{
		n:         SPQR_EXECUTE_HOST_FILTER,
		shortName: "execute host filter",
		initBoot: func() string {
			return ""
		},
	},
	{
		n:         SPQR_SHARDING_KEY,
		shortName: "sharding key",
		initBoot: func() string {
			return ""
		},
	},
	{
		n:         SPQR_DISTRIBUTION_KEY,
		shortName: "distribution key",
		initBoot: func() string {
			return ""
		},
		assign: func(sph SessionParamsHolder, _ string, val string) error {
			sph.RecordVirtualParam(VirtualParamLevelStatement, SPQR_DISTRIBUTION_KEY, val)
			return nil
		},
	},
	{
		n:         SPQR_DISTRIBUTED_RELATION,
		shortName: "distributed relation",
		initBoot: func() string {
			return ""
		},
		show: func(_ SessionParamsHolder) (string, error) {
			return "", spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "parameter \"%s\" isn't user accessible",
				SPQR_DISTRIBUTED_RELATION)
		},
	},
	{
		n:         SPQR_NOTICE_MESSAGE_FORMAT,
		shortName: "notice message format",
		initBoot: func() string {
			return config.RouterConfig().NoticeMessageFormat
		},
	},
	{
		n:         SPQR_TARGET_SESSION_ATTRS,
		shortName: "target session attrs",
		initBoot: func() string {
			return config.RouterConfig().Qr.DefaultTSA
		},
		assign: func(sph SessionParamsHolder, level string, val string) error {
			switch val {
			case config.TargetSessionAttrsAny,
				config.TargetSessionAttrsDClocal,
				config.TargetSessionAttrsPS,
				config.TargetSessionAttrsPR,
				config.TargetSessionAttrsRW,
				config.TargetSessionAttrsSmartRW,
				config.TargetSessionAttrsRO:
				sph.RecordVirtualParam(level, SPQR_TARGET_SESSION_ATTRS, val)
			}
			return nil
		},
		show: func(sph SessionParamsHolder) (string, error) {
			return string(sph.GetTsa()), nil
		},
	},
}

func (cl *SimpleSessionParamHandler) FindBoolGUC(n string) (BoolGUC, error) {
	return FindBoolGUC(n)
}

func (cl *SimpleSessionParamHandler) FindStrGUC(n string) (StrGUC, error) {
	return FindStrGUC(n)
}

func FindBoolGUC(n string) (*BoolGUCimpl, error) {
	for _, guc := range BoolGUCs {
		if guc.n == n {
			return guc, nil
		}
	}
	return nil, fmt.Errorf("unknown GUC: %s", n)
}

func FindStrGUC(n string) (*StrGUCimpl, error) {
	switch n {
	case SPQR_TARGET_SESSION_ATTRS_ALIAS,
		SPQR_TARGET_SESSION_ATTRS_ALIAS_2:
		n = SPQR_TARGET_SESSION_ATTRS
	}
	for _, guc := range StrGUCs {
		if guc.n == n {
			return guc, nil
		}
	}
	return nil, fmt.Errorf("unknown GUC: %s", n)
}

func InitGUCs() {
	for i := range BoolGUCs {
		BoolGUCs[i].InitBoot()
	}
	for i := range StrGUCs {
		StrGUCs[i].InitBoot()
	}
}

func NewSimpleHandler(t string, showNotice bool, ds string) SessionParamsHolder {
	seed := rand.IntN(math.MaxInt)

	noticeVal := "no"
	if showNotice {
		noticeVal = "ok"
	}

	return &SimpleSessionParamHandler{
		params: map[string]ParamVisibility{},

		seed: seed,

		startupParameters: map[string]string{},

		activeParamSet: map[string]string{
			SPQR_DISTRIBUTION: "default",
			SPQR_REPLY_NOTICE: noticeVal,
		},
		defaultTsa:            t,
		defaultCommitStrategy: ds,
	}
}
