package qdb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeStatements(t *testing.T) {
	create := NewQdbStatement(CmdPut, "a", "v1").WithCondition(ConditionKeyAbsent, "a", "", "a")
	update := NewQdbStatement(CmdPut, "a", "v2").WithCondition(ConditionKeyPresent, "a", "", "a")
	drop := NewQdbStatement(CmdDelete, "a", "").WithCondition(ConditionKeyPresent, "a", "", "a")
	child := NewQdbStatement(CmdPut, "b", "child").WithCondition(ConditionKeyAbsent, "b", "", "b")
	other := NewQdbStatementExt(CmdPut, "a", "v3", "other").WithCondition(ConditionKeyAbsent, "a", "", "a")

	for _, tc := range []struct {
		name string
		in   []QdbStatement
		want []QdbStatement
		err  string
	}{
		{"create twice", []QdbStatement{create, create}, nil, "a already exists"},
		{"update after delete", []QdbStatement{drop, update}, nil, "a not found"},
		{"separate maps", []QdbStatement{create, other}, []QdbStatement{create, other}, ""},
		{"create then delete", []QdbStatement{create, drop}, []QdbStatement{
			NewQdbStatement(CmdDelete, "a", "").WithCondition(ConditionKeyAbsent, "a", "", "a"),
		}, ""},
		{"recreate", []QdbStatement{drop, create}, []QdbStatement{
			NewQdbStatement(CmdPut, "a", "v1").WithCondition(ConditionKeyPresent, "a", "", "a"),
		}, ""},
		{"read latest value", []QdbStatement{create, update, child.WithCondition(ConditionKeyEqual, "a", "v2", "a")}, []QdbStatement{
			NewQdbStatement(CmdPut, "a", "v2").WithCondition(ConditionKeyAbsent, "a", "", "a"), child,
		}, ""},
		{"stale value", []QdbStatement{create, child.WithCondition(ConditionKeyEqual, "a", "v2", "a")}, nil, `a not equal to "v2"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeStatements(tc.in)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
