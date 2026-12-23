package plan

import (
	"context"
	"fmt"
	"maps"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/planopts"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/tsa"
	"github.com/pg-sharding/spqr/pkg/tupleslot"
	"github.com/pg-sharding/spqr/router/server"
)

type BasePlan struct {
	H planopts.PlanOpts
}

func (b *BasePlan) Opts() *planopts.PlanOpts {
	return &b.H
}

func (b *BasePlan) OverwriteQueryIsCommon() bool {
	return false
}

type Plan interface {
	Stmt() lyx.Node
	SetStmt(lyx.Node)

	Opts() *planopts.PlanOpts

	ExecutionTargets() []kr.ShardKey
	GetGangMemberMsg(sh kr.ShardKey) string

	OverwriteQueryIsCommon() bool

	/* get SubPlan if any */

	RunSlice(server.Server) error
	PrepareRunSlice(server.Server) error

	Subplan() Plan
}

type ScatterPlan struct {
	BasePlan

	SubPlan Plan

	/* explicitly set-up link to next slice */
	SubSlice Plan

	stmt lyx.Node

	/* To decide if query is OK even in DRH = BLOCK */
	IsDDL  bool
	Forced bool

	PrepareRunF func() error `json:"-"`

	RunF func(server.Server) error `json:"-"`

	OverwriteQuery       map[string]string
	CommonOverwriteQuery string
	OvQueryIsCommon      bool

	OverwriteCC *pgproto3.CommandComplete
	/* Empty means execute everywhere */
	ExecTargets []kr.ShardKey
}

func (sp *ScatterPlan) ExecutionTargets() []kr.ShardKey {
	if sp.ExecTargets == nil {
		if sp.SubSlice == nil {
			return nil
		}
		return sp.Subplan().ExecutionTargets()
	}

	return sp.ExecTargets
}

func (sp *ScatterPlan) Stmt() lyx.Node {
	return sp.stmt
}

func (sp *ScatterPlan) SetStmt(n lyx.Node) {
	sp.stmt = n
}

func (sp *ScatterPlan) GetGangMemberMsg(sh kr.ShardKey) string {
	if msg, ok := sp.OverwriteQuery[sh.Name]; ok {
		return msg
	}
	if sp.OvQueryIsCommon {
		return sp.CommonOverwriteQuery
	}
	return ""
}

func (sp *ScatterPlan) SetCommonOverwriteQuery(query string) {
	sp.OverwriteQuery = nil
	sp.CommonOverwriteQuery = query
	sp.OvQueryIsCommon = true
}

func (sp *ScatterPlan) SetOverwriteQueries(queries map[string]string) {
	sp.OverwriteQuery = queries
	sp.CommonOverwriteQuery = ""
	sp.OvQueryIsCommon = false
}

func (sp *ScatterPlan) HasOverwriteQuery() bool {
	return sp.OverwriteQuery != nil || sp.OvQueryIsCommon
}

func (sp *ScatterPlan) OverwriteQueryIsCommon() bool {
	return sp.OvQueryIsCommon
}

func (sp *ScatterPlan) Subplan() Plan {
	return sp.SubSlice
}

func (sp *ScatterPlan) PrepareRunSlice(_ server.Server) error {
	if sp.PrepareRunF != nil {
		/* prepare our slice */
		if err := sp.PrepareRunF(); err != nil {
			return err
		}
	}
	return nil
}

func (sp *ScatterPlan) RunSlice(serv server.Server) error {
	if sp.RunF == nil {
		return fmt.Errorf("execution failed, run function missing")
	}
	return sp.RunF(serv)
}

var _ Plan = &ScatterPlan{}

type ModifyTable struct {
	BasePlan
	stmt        lyx.Node
	ExecTargets []kr.ShardKey
}

/* XXX: validate and reject incompatible query maps */
func (sp *ScatterPlan) combineOverwriteQueries(plans ...*ScatterPlan) {
	sp.OverwriteQuery = make(map[string]string)
	sp.CommonOverwriteQuery = ""
	sp.OvQueryIsCommon = false

	for _, p := range plans {
		if p.OvQueryIsCommon && p.ExecutionTargets() == nil {
			sp.CommonOverwriteQuery = p.CommonOverwriteQuery
			sp.OvQueryIsCommon = true
			clear(sp.OverwriteQuery)
		} else if p.OvQueryIsCommon {
			for _, target := range p.ExecutionTargets() {
				sp.OverwriteQuery[target.Name] = p.CommonOverwriteQuery
			}
		}
		maps.Copy(sp.OverwriteQuery, p.OverwriteQuery)
	}
}

func (mt *ModifyTable) ExecutionTargets() []kr.ShardKey {
	return mt.ExecTargets
}

func (mt *ModifyTable) Stmt() lyx.Node {
	return mt.stmt
}

func (mt *ModifyTable) SetStmt(n lyx.Node) {
	mt.stmt = n
}

func (mt *ModifyTable) GetGangMemberMsg(kr.ShardKey) string {
	return ""
}

func (mt *ModifyTable) Subplan() Plan {
	return nil
}

func (mt *ModifyTable) RunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

func (mt *ModifyTable) PrepareRunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

var _ Plan = &ModifyTable{}

type ShardDispatchPlan struct {
	BasePlan

	/* Subplan */

	SP   Plan
	RunF func(server.Server) error `json:"-"`

	OverWriteQuery string

	PStmt              lyx.Node
	ExecTarget         kr.ShardKey
	TargetSessionAttrs tsa.TSA
}

func (sms *ShardDispatchPlan) ExecutionTargets() []kr.ShardKey {
	return []kr.ShardKey{sms.ExecTarget}
}

func (sms *ShardDispatchPlan) Stmt() lyx.Node {
	return sms.PStmt
}

func (sms *ShardDispatchPlan) SetStmt(n lyx.Node) {
	sms.PStmt = n
}

func (sms *ShardDispatchPlan) GetGangMemberMsg(kr.ShardKey) string {
	return sms.OverWriteQuery
}

func (sms *ShardDispatchPlan) Subplan() Plan {
	return sms.SP
}

func (sms *ShardDispatchPlan) PrepareRunSlice(server.Server) error {
	return nil
}

func (sms *ShardDispatchPlan) RunSlice(serv server.Server) error {
	if sms.RunF == nil {
		return fmt.Errorf("execution failed, run function missing")
	}
	return sms.RunF(serv)
}

var _ Plan = &ShardDispatchPlan{}

type RandomDispatchPlan struct {
	BasePlan

	stmt        lyx.Node
	ExecTargets []kr.ShardKey
}

func (rdp *RandomDispatchPlan) ExecutionTargets() []kr.ShardKey {
	return rdp.ExecTargets
}

func (rdp *RandomDispatchPlan) Stmt() lyx.Node {
	return rdp.stmt
}

func (rdp *RandomDispatchPlan) SetStmt(n lyx.Node) {
	rdp.stmt = n
}

func (rdp *RandomDispatchPlan) GetGangMemberMsg(kr.ShardKey) string {
	return ""
}

func (rdp *RandomDispatchPlan) Subplan() Plan {
	return nil
}

func (rdp *RandomDispatchPlan) RunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

func (rdp *RandomDispatchPlan) PrepareRunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

var _ Plan = &RandomDispatchPlan{}

type VirtualPlan struct {
	BasePlan

	stmt lyx.Node

	OverwriteCC *pgproto3.CommandComplete
	TTS         *tupleslot.TupleTableSlot
	SubPlan     Plan
}

func (vp *VirtualPlan) ExecutionTargets() []kr.ShardKey {
	if vp.SubPlan == nil {
		return nil
	}
	return vp.SubPlan.ExecutionTargets()
}

func (vp *VirtualPlan) Stmt() lyx.Node {
	return vp.stmt
}

func (vp *VirtualPlan) SetStmt(n lyx.Node) {
	vp.stmt = n
}

func (vp *VirtualPlan) GetGangMemberMsg(kr.ShardKey) string {
	return ""
}

func (vp *VirtualPlan) Subplan() Plan {
	return vp.SubPlan
}

func (vp *VirtualPlan) RunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

func (vp *VirtualPlan) PrepareRunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

var _ Plan = &VirtualPlan{}

type DataRowCustomProcess struct {
	Plan
	stmt lyx.Node

	OpaqueInfo any `json:"-"`
	/* XXX: this is fragile API, which in vulnerable to underlying gang runtime change.
	* We need better finalize step here. */
	// Returning nil suppresses a row.
	CustomRowProcess func(*pgproto3.DataRow, kr.ShardKey, any) *pgproto3.DataRow `json:"-"`
	// Reset state for each execution, using the final dispatch targets.
	PrepareCustomRowProcess func([]kr.ShardKey) any `json:"-"`
}

func (rf *DataRowCustomProcess) Stmt() lyx.Node {
	return rf.stmt
}

func (rf *DataRowCustomProcess) SetStmt(n lyx.Node) {
	rf.stmt = n
}

func RowFilter(filterShard kr.ShardKey) func(*pgproto3.DataRow, kr.ShardKey, any) *pgproto3.DataRow {
	return func(row *pgproto3.DataRow, shard kr.ShardKey, _ any) *pgproto3.DataRow {
		if shard.Name == filterShard.Name {
			return row
		}
		return nil
	}
}

var _ Plan = &DataRowCustomProcess{}

type CopyPlan struct {
	BasePlan

	stmt        lyx.Node
	ExecTargets []kr.ShardKey
}

func (cs *CopyPlan) ExecutionTargets() []kr.ShardKey {
	return cs.ExecTargets
}

func (cs *CopyPlan) Stmt() lyx.Node {
	return cs.stmt
}

func (cs *CopyPlan) SetStmt(n lyx.Node) {
	cs.stmt = n
}

func (cs *CopyPlan) GetGangMemberMsg(kr.ShardKey) string {
	return ""
}

func (cs *CopyPlan) Subplan() Plan {
	return nil
}

func (cs *CopyPlan) RunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

func (cs *CopyPlan) PrepareRunSlice(server.Server) error {
	return fmt.Errorf("unexpected run function call")
}

var _ Plan = &CopyPlan{}

const NOSHARD = ""

func ExecTargetsEqual(l, r []kr.ShardKey) bool {
	if len(l) == 0 || len(r) == 0 {
		return len(l) == len(r)
	}

	lSet := make(map[string]struct{}, len(l))
	for _, target := range l {
		lSet[target.Name] = struct{}{}
	}
	rSet := make(map[string]struct{}, len(r))
	for _, target := range r {
		rSet[target.Name] = struct{}{}
	}

	return maps.Equal(lSet, rSet)
}

/* XXX: check subplan here? */
func mergeExecTargets(l, r []kr.ShardKey) []kr.ShardKey {
	/* XXX: nil means all */
	if l == nil {
		return nil
	}
	/* XXX: nil means all */
	if r == nil {
		return nil
	}
	ret := l

	rightMap := map[string]struct{}{}
	for _, e := range l {
		rightMap[e.Name] = struct{}{}
	}

	for _, e := range r {
		if _, ok := rightMap[e.Name]; ok {
			continue
		}
		ret = append(ret, e)
	}

	return ret
}

func Combine(p1, p2 Plan) Plan {
	return CombineContext(context.Background(), p1, p2)
}

func CombineContext(ctx context.Context, p1, p2 Plan) Plan {
	if p1 == nil && p2 == nil {
		return nil
	}
	if p1 == nil {
		return p2
	}
	if p2 == nil {
		return p1
	}

	spqrlog.FromContext(ctx).Debug().
		Interface("plan1", p1).
		Interface("plan2", p2).
		Msg("combine two plans")

	switch v := p1.(type) {
	case *DataRowCustomProcess:
		return &DataRowCustomProcess{
			Plan:                    CombineContext(ctx, v.Plan, p2),
			OpaqueInfo:              v.OpaqueInfo,
			CustomRowProcess:        v.CustomRowProcess,
			PrepareCustomRowProcess: v.PrepareCustomRowProcess,
		}
	}

	switch v := p2.(type) {
	// let p2 be always non-virtual, except for p1 & p2 both virtual
	case *VirtualPlan:
		p1, p2 = p2, p1
	case *DataRowCustomProcess:
		return &DataRowCustomProcess{
			Plan:                    CombineContext(ctx, p1, v.Plan),
			OpaqueInfo:              v.OpaqueInfo,
			CustomRowProcess:        v.CustomRowProcess,
			PrepareCustomRowProcess: v.PrepareCustomRowProcess,
		}
	}

	basePlan := BasePlan{H: planopts.PlanOpts{
		AutoLinearize: p1.Opts().AutoLinearize || p2.Opts().AutoLinearize,
	}}

	switch shq1 := p1.(type) {
	case *VirtualPlan:
		return p2
	case *ScatterPlan:
		merged := &ScatterPlan{
			BasePlan:       basePlan,
			OverwriteQuery: make(map[string]string),
			ExecTargets:    mergeExecTargets(p1.ExecutionTargets(), p2.ExecutionTargets()),
		}
		// XXX: is this bad?
		switch shq2 := p2.(type) {
		case *ScatterPlan:
			merged.combineOverwriteQueries(shq1, shq2)
		case *RandomDispatchPlan:
			return p1
		default:
			merged.combineOverwriteQueries(shq1)
		}

		return merged
	case *RandomDispatchPlan:
		return p2
	case *ShardDispatchPlan:
		switch shq2 := p2.(type) {
		case *RandomDispatchPlan:
			return p1
		case *ScatterPlan:
			return &ScatterPlan{
				BasePlan:    basePlan,
				ExecTargets: mergeExecTargets(p1.ExecutionTargets(), p2.ExecutionTargets()),
			}
		case *ShardDispatchPlan:
			if ExecTargetsEqual(shq1.ExecutionTargets(), shq2.ExecutionTargets()) {
				return p1
			} else {
				return &ScatterPlan{
					BasePlan:    basePlan,
					ExecTargets: mergeExecTargets(p1.ExecutionTargets(), p2.ExecutionTargets()),
				}
			}
		}
	}

	/* execute on all shards */
	return &ScatterPlan{BasePlan: basePlan}
}
