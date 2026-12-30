package transaction

import (
	"context"

	proto "github.com/pg-sharding/spqr/pkg/protos"
)

type TransactionMgr interface {
	// Gets txn batch size
	//meta:read
	GetTxnBatchSize() uint16

	Transactional
	//meta:read
	XRecords() []*XRecord
	ApplyXRecords(ctx context.Context, records []*XRecord) error
}

type Transactional interface {
	Begin(ctx context.Context) error
	Rollback(ctx context.Context) error
	Commit(ctx context.Context) error
}

type XRecord struct {
	MethodName string
	Args       []string
}

func XRecordFromProto(record *proto.XRecord) *XRecord {
	if record == nil {
		return nil
	}

	return &XRecord{
		MethodName: record.MethodName,
		Args:       record.Args,
	}
}

func XRecordToProto(record *XRecord) *proto.XRecord {
	if record == nil {
		return nil
	}

	return &proto.XRecord{
		MethodName: record.MethodName,
		Args:       record.Args,
	}
}
