package qdb

import (
	"fmt"
	"reflect"

	"github.com/google/uuid"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
)

const (
	CmdPut = iota
	CmdDelete
	CmdNoop
)

const (
	ConditionKeyAbsent = iota
	ConditionKeyPresent
	ConditionKeyEqual
)

const DefaultMaxTxnSize uint16 = 128 // like ETCD max-txn-ops default value

type QdbCmd struct {
	Type       int32
	Key        string
	Value      any
	WithPrefix bool
}

type QdbCondition struct {
	Key   string
	Value any
	Type  int32

	Subject string
}

func NewQdbCondition(condType int32, key string, value any, subject string) QdbCondition {
	return QdbCondition{Type: condType, Key: key, Value: value, Subject: subject}
}

func (cond QdbCondition) failureError() error {
	switch cond.Type {
	case ConditionKeyAbsent:
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "%s already exists", cond.Subject)
	case ConditionKeyPresent:
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "%s not found", cond.Subject)
	case ConditionKeyEqual:
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "%s not equal to \"%s\"", cond.Subject, cond.Value)
	default:
		return spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "malformed condition type: %d for key %q", cond.Type, cond.Key)
	}
}

type QdbStatement struct {
	Cmd        QdbCmd
	Conditions []QdbCondition
	// for case when qdb have more than one KV-storage
	Extension string
}

func (stmt QdbStatement) WithCondition(condType int32, key string, value any, subject string) QdbStatement {
	stmt.Conditions = append(stmt.Conditions, NewQdbCondition(condType, key, value, subject))
	return stmt
}

func (stmt QdbStatement) WithPrefix() QdbStatement {
	stmt.Cmd.WithPrefix = true
	return stmt
}

func NewQdbStatement(cmdType int32, key string, value any) QdbStatement {
	return QdbStatement{Cmd: QdbCmd{Type: cmdType, Key: key, Value: value}}
}

func NewQdbStatementExt(cmdType int32, key string, value any, extension string) QdbStatement {
	stmt := NewQdbStatement(cmdType, key, value)
	stmt.Extension = extension
	return stmt
}

func normalizeStatements(statements []QdbStatement) ([]QdbStatement, error) {
	type stateKey struct {
		extension string
		key       string
	}
	positions := make(map[stateKey]int, len(statements))
	result := make([]QdbStatement, 0, len(statements))
	for _, stmt := range statements {
		var pending []QdbCondition
		for _, cond := range stmt.Conditions {
			i, known := positions[stateKey{stmt.Extension, cond.Key}]
			if !known {
				pending = append(pending, cond)
				continue
			}

			prev := result[i].Cmd
			switch cond.Type {
			case ConditionKeyAbsent:
				if prev.Type == CmdDelete {
					continue
				}
			case ConditionKeyPresent:
				if prev.Type == CmdPut {
					continue
				}
			case ConditionKeyEqual:
				if prev.Type == CmdPut && reflect.DeepEqual(prev.Value, cond.Value) {
					continue
				}
			}
			return nil, cond.failureError()
		}

		// etcd permits only one write per key, but earlier preconditions still apply.
		key := stateKey{stmt.Extension, stmt.Cmd.Key}
		if i, ok := positions[key]; ok {
			result[i].Cmd = stmt.Cmd
			result[i].Conditions = append(result[i].Conditions, pending...)
		} else {
			positions[key] = len(result)
			stmt.Conditions = pending
			result = append(result, stmt)
		}
	}
	return result, nil
}

type QdbTransaction struct {
	transactionId uuid.UUID
	commands      []QdbStatement
}

func (t *QdbTransaction) Id() uuid.UUID {
	return t.transactionId
}

func NewTransaction() (*QdbTransaction, error) {
	transactionId := uuid.New()
	return &QdbTransaction{transactionId: transactionId, commands: make([]QdbStatement, 0)}, nil
}

func NewTransactionWithCmd(transactionId uuid.UUID, commands []QdbStatement) *QdbTransaction {
	return &QdbTransaction{transactionId: transactionId, commands: commands}
}

func (t *QdbTransaction) Append(qdbCommands []QdbStatement) error {
	if len(qdbCommands) == 0 {
		return fmt.Errorf("cant't add empty list of DB changes to transaction %s", t.transactionId)
	}
	t.commands = append(t.commands, qdbCommands...)
	return nil
}

func (t *QdbTransaction) Validate() error {
	if len(t.commands) == 0 {
		return fmt.Errorf("transaction %s haven't statements", t.transactionId)
	}
	return nil
}
