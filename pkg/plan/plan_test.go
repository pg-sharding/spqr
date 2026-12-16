package plan_test

import (
	"testing"

	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCombineReturnsInputPlan(t *testing.T) {
	t.Parallel()

	sh1 := kr.ShardKey{Name: "sh1"}

	shard := &plan.ShardDispatchPlan{ExecTarget: sh1}
	virtual := &plan.VirtualPlan{}
	random := &plan.RandomDispatchPlan{}
	scatter := &plan.ScatterPlan{
		ExecTargets:    []kr.ShardKey{sh1},
		OverwriteQuery: map[string]string{"sh1": "q1"},
	}

	for _, tt := range []struct {
		name string
		p1   plan.Plan
		p2   plan.Plan
		want plan.Plan
	}{
		{name: "both plans are nil"},
		{name: "first plan is nil", p2: shard, want: shard},
		{name: "second plan is nil", p1: shard, want: shard},
		{name: "shard plans with the same target", p1: shard, p2: shard, want: shard},
		{name: "virtual plan and shard plan", p1: virtual, p2: shard, want: shard},
		{name: "shard plan and virtual plan", p1: shard, p2: virtual, want: shard},
		{name: "scatter plan and virtual plan", p1: scatter, p2: virtual, want: scatter},
		{name: "random dispatch plan and shard plan", p1: random, p2: shard, want: shard},
		{name: "shard plan and random dispatch plan", p1: shard, p2: random, want: shard},
		{name: "scatter plan and random dispatch plan", p1: scatter, p2: random, want: scatter},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := plan.Combine(tt.p1, tt.p2)
			if tt.want == nil {
				assert.Nil(t, got)
				return
			}
			assert.Same(t, tt.want, got)
		})
	}
}

func TestCombineMergesPlans(t *testing.T) {
	t.Parallel()

	sh1 := kr.ShardKey{Name: "sh1"}
	sh2 := kr.ShardKey{Name: "sh2"}

	shard1 := &plan.ShardDispatchPlan{ExecTarget: sh1}
	shard2 := &plan.ShardDispatchPlan{ExecTarget: sh2}
	scatter1 := &plan.ScatterPlan{
		ExecTargets:    []kr.ShardKey{sh1},
		OverwriteQuery: map[string]string{"sh1": "q1"},
	}
	scatter2 := &plan.ScatterPlan{
		ExecTargets:    []kr.ShardKey{sh2},
		OverwriteQuery: map[string]string{"sh2": "q2"},
	}

	t.Run("shard plans with different targets", func(t *testing.T) {
		sp, ok := plan.Combine(shard1, shard2).(*plan.ScatterPlan)
		require.True(t, ok)
		assert.Equal(t, []kr.ShardKey{sh1, sh2}, sp.ExecTargets)
	})

	t.Run("shard plan and scatter plan", func(t *testing.T) {
		sp, ok := plan.Combine(shard1, scatter2).(*plan.ScatterPlan)
		require.True(t, ok)
		assert.Equal(t, []kr.ShardKey{sh1, sh2}, sp.ExecTargets)
	})

	t.Run("two scatter plans", func(t *testing.T) {
		sp, ok := plan.Combine(scatter1, scatter2).(*plan.ScatterPlan)
		require.True(t, ok)
		assert.Equal(t, []kr.ShardKey{sh1, sh2}, sp.ExecTargets)
		assert.Equal(t, "q1", sp.GetGangMemberMsg(sh1))
		assert.Equal(t, "q2", sp.GetGangMemberMsg(sh2))
	})

	t.Run("row processor keeps the combined plan", func(t *testing.T) {
		rowPlan := &plan.DataRowCustomProcess{Plan: shard1, OpaqueInfo: "row"}
		dp, ok := plan.Combine(shard1, rowPlan).(*plan.DataRowCustomProcess)
		require.True(t, ok)
		assert.Same(t, shard1, dp.Plan)
		assert.Equal(t, "row", dp.OpaqueInfo)
	})
}
