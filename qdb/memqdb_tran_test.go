package qdb

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPackMemqdbCommands(t *testing.T) {
	is := assert.New(t)

	memqdb, err := NewMemQDB("")
	is.NoError(err)
	relation := &DistributedRelation{
		Name: "r1",
		DistributionKey: []DistributionKeyEntry{
			{
				Column:       "c1",
				HashFunction: "",
			},
		},
	}
	distribution1 := NewDistribution("ds1", []string{ColumnTypeUinteger})
	distribution2 := NewDistribution("ds2", []string{ColumnTypeInteger})
	t.Run("test happy path pack commands", func(_ *testing.T) {
		commands := []QdbStatement{
			{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
			{Cmd: QdbCmd{Type: CmdPut, Key: relation.Name, Value: distribution1.ID}, Extension: MapRelationDistribution},
			{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: MapDistributions},
		}
		actual, _, err := memqdb.packMemqdbCommands(commands)
		is.NoError(err)
		expected := []Command{
			NewUpdateCommand(memqdb.State.Distributions, distribution1.ID, distribution1),
			NewUpdateCommand(memqdb.State.RelationDistribution, relation.Name, distribution1.ID),
			NewUpdateCommand(memqdb.State.Distributions, distribution2.ID, distribution2),
		}
		is.Equal(expected, actual)
	})
	t.Run("fail: invalid extension", func(_ *testing.T) {
		commands := []QdbStatement{
			{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
			{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: "testMap1"},
		}
		_, _, err := memqdb.packMemqdbCommands(commands)
		is.EqualError(err, "not implemented for transaction memqdb part testMap1")
	})
}

func TestPackMemqdbConditions(t *testing.T) {
	is := assert.New(t)
	q, err := NewMemQDB("")
	is.NoError(err)

	put := QdbStatement{Cmd: QdbCmd{Type: CmdPut, Key: "r1", Value: "ds1"}, Extension: MapRelationDistribution}
	_, conditions, err := q.packMemqdbCommands([]QdbStatement{
		put.WithCondition(ConditionKeyAbsent, "r1", nil, "test").WithCondition(ConditionKeyPresent, "r2", nil, "test2"),
	})
	is.NoError(err)
	if !is.Len(conditions, 2) {
		return
	}
	is.NoError(conditions[0]())
	is.Error(conditions[1]())
	q.State.RelationDistribution["r1"] = "ds1"
	q.State.RelationDistribution["r2"] = "ds1"
	is.Error(conditions[0]())
	is.NoError(conditions[1]())
}

func TestMemQdbTransactions(t *testing.T) {
	is := assert.New(t)
	ctx := context.TODO()

	distribution1 := NewDistribution("ds1", []string{ColumnTypeUinteger})
	distribution2 := NewDistribution("ds2", []string{ColumnTypeInteger})
	distribution3 := NewDistribution("ds3", []string{ColumnTypeVarchar})
	t.Run("test Begin tran", func(t *testing.T) {
		t.Run("simple begin tran success", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			tran, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran)
			is.NoError(err)
			is.Equal(tran.transactionId, memqdb.activeTransaction)
		})
		t.Run("2 begin tran success", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			tran1, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran1)
			is.NoError(err)
			is.Equal(tran1.transactionId, memqdb.activeTransaction)

			tran2, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran2)
			is.NoError(err)
			is.Equal(tran2.transactionId, memqdb.activeTransaction)
		})
	})
	t.Run("test exec no tran", func(t *testing.T) {
		t.Run("happy path", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			commands := []QdbStatement{
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: MapDistributions},
			}
			err = memqdb.ExecNoTransaction(ctx, commands)
			is.NoError(err)
			actual, err := memqdb.ListDistributions(ctx)
			is.NoError(err)
			is.Equal([]*Distribution{distribution1, distribution2}, actual)
		})
		t.Run("2 sequential runs", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			commands := []QdbStatement{
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: MapDistributions},
			}
			err = memqdb.ExecNoTransaction(ctx, commands)
			is.NoError(err)

			commands = []QdbStatement{
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution3.ID, Value: distribution3}, Extension: MapDistributions},
			}
			err = memqdb.ExecNoTransaction(ctx, commands)
			is.NoError(err)

			actual, err := memqdb.ListDistributions(ctx)
			is.NoError(err)
			is.Equal([]*Distribution{distribution1, distribution2, distribution3}, actual)
		})
	})
	t.Run("test commit tran", func(t *testing.T) {
		t.Run("happy path commit tran", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			tran, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran)
			is.NoError(err)
			commands := []QdbStatement{
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: MapDistributions},
			}
			err = tran.Append(commands)
			is.NoError(err)
			err = memqdb.CommitTransaction(ctx, tran)
			is.NoError(err)
			actual, err := memqdb.ListDistributions(ctx)
			is.NoError(err)
			is.Equal([]*Distribution{distribution1, distribution2}, actual)
		})
		t.Run("fail commit tran after begin another tran", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			tran1, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran1)
			is.NoError(err)
			commands := []QdbStatement{
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution1.ID, Value: distribution1}, Extension: MapDistributions},
				{Cmd: QdbCmd{Type: CmdPut, Key: distribution2.ID, Value: distribution2}, Extension: MapDistributions},
			}
			err = tran1.Append(commands)
			is.NoError(err)

			tran2, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran2)
			is.NoError(err)

			err = memqdb.CommitTransaction(ctx, tran1)
			is.EqualError(err, fmt.Sprintf("transaction '%s' can't be committed", tran1.Id()))
		})
		t.Run("fails invalid tran", func(_ *testing.T) {
			memqdb, err := NewMemQDB("")
			is.NoError(err)
			tran1, err := NewTransaction()
			is.NoError(err)
			err = memqdb.BeginTransaction(ctx, tran1)
			is.NoError(err)
			statements := []QdbStatement{}
			_ = tran1.Append(statements) //handling this error was skipped intentionally
			err = memqdb.CommitTransaction(ctx, tran1)
			is.EqualError(err, fmt.Sprintf("invalid transaction %s: transaction %s haven't statements", tran1.Id(), tran1.Id()))
		})
	})
}

func TestCreateKeyRangeQdbStatements(t *testing.T) {
	t.Run("no locked key range", func(t *testing.T) {
		is := assert.New(t)
		memQdb, err := NewMemQDB("")
		is.NoError(err)

		keyRange := &KeyRange{
			KeyRangeID:     "krid1",
			LowerBound:     [][]byte{[]byte("1")},
			ShardID:        "sh1",
			DistributionId: "ds1",
			Locked:         false,
		}
		actual, err := memQdb.createKeyRangeQdbStatements(keyRange)
		is.NoError(err)
		expected := []QdbStatement{
			{
				Cmd: QdbCmd{Type: CmdPut, Key: "krid1", Value: keyRangeToInternal(keyRange)},
				Conditions: []QdbCondition{
					{Key: "krid1", Value: "", Type: ConditionKeyAbsent, Subject: "key range \"krid1\""},
				},
				Extension: "Krs",
			},
			{
				Cmd: QdbCmd{Type: CmdNoop, Key: "", Value: ""},
				Conditions: []QdbCondition{
					{Key: "ds1", Value: "", Type: ConditionKeyPresent, Subject: "distribution \"ds1\""},
				},
				Extension: MapDistributions,
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: false},
				Extension: "Locks",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: false},
				Extension: "Freq",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: 1},
				Extension: MapKrVersions,
			},
		}
		is.Equal(expected, actual)
	})
	t.Run("key range, no defined lock", func(t *testing.T) {
		is := assert.New(t)
		memQdb, err := NewMemQDB("")
		is.NoError(err)

		keyRange := &KeyRange{
			KeyRangeID:     "krid1",
			LowerBound:     [][]byte{[]byte("1")},
			ShardID:        "sh1",
			DistributionId: "ds1",
		}
		actual, err := memQdb.createKeyRangeQdbStatements(keyRange)
		is.NoError(err)
		expected := []QdbStatement{
			{
				Cmd: QdbCmd{Type: CmdPut, Key: "krid1", Value: keyRangeToInternal(keyRange)},
				Conditions: []QdbCondition{
					{Key: "krid1", Value: "", Type: ConditionKeyAbsent, Subject: "key range \"krid1\""},
				},
				Extension: "Krs",
			},
			{
				Cmd: QdbCmd{Type: CmdNoop, Key: "", Value: ""},
				Conditions: []QdbCondition{
					{Key: "ds1", Value: "", Type: ConditionKeyPresent, Subject: "distribution \"ds1\""},
				},
				Extension: MapDistributions,
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: false},
				Extension: "Locks",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: false},
				Extension: "Freq",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: 1},
				Extension: MapKrVersions,
			},
		}
		is.Equal(expected, actual)
	})
	t.Run("locked key range", func(t *testing.T) {
		is := assert.New(t)
		memQdb, err := NewMemQDB("")
		is.NoError(err)
		keyRange := &KeyRange{
			KeyRangeID:     "krid1",
			LowerBound:     [][]byte{[]byte("1")},
			ShardID:        "sh1",
			DistributionId: "ds1",
			Locked:         true,
		}
		actual, err := memQdb.createKeyRangeQdbStatements(keyRange)
		is.NoError(err)
		expected := []QdbStatement{
			{
				Cmd: QdbCmd{Type: CmdPut, Key: "krid1", Value: keyRangeToInternal(keyRange)},
				Conditions: []QdbCondition{
					{Key: "krid1", Value: "", Type: ConditionKeyAbsent, Subject: "key range \"krid1\""},
				},
				Extension: "Krs",
			},
			{
				Cmd: QdbCmd{Type: CmdNoop, Key: "", Value: ""},
				Conditions: []QdbCondition{
					{Key: "ds1", Value: "", Type: ConditionKeyPresent, Subject: "distribution \"ds1\""},
				},
				Extension: MapDistributions,
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: true},
				Extension: "Locks",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: true},
				Extension: "Freq",
			},
			{
				Cmd:       QdbCmd{Type: CmdPut, Key: "krid1", Value: 1},
				Extension: MapKrVersions,
			},
		}
		is.Equal(expected, actual)
	})
}

func TestDropKeyRangeQdbStatements(t *testing.T) {
	t.Run("test drop key range happy path", func(t *testing.T) {
		is := assert.New(t)
		memQdb, err := NewMemQDB("")
		is.NoError(err)
		actual, err := memQdb.dropKeyRangeQdbStatements("testKr")
		is.NoError(err)
		expected := []QdbStatement{
			{
				Cmd:        QdbCmd{Type: CmdDelete, Key: "testKr", Value: ""},
				Conditions: []QdbCondition{{Key: "testKr", Value: "", Type: ConditionKeyPresent, Subject: "key range \"testKr\""}},
				Extension:  "Krs",
			},
			{
				Cmd:       QdbCmd{Type: CmdDelete, Key: "testKr", Value: ""},
				Extension: "Locks",
			},
			{
				Cmd:       QdbCmd{Type: CmdDelete, Key: "testKr", Value: ""},
				Extension: "Freq",
			},
		}
		is.Equal(expected, actual)
	})
}
