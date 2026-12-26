package provider

import (
	"context"

	"github.com/pg-sharding/spqr/coordinator"
	"github.com/pg-sharding/spqr/pkg/models"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	mtran "github.com/pg-sharding/spqr/pkg/models/transaction"
	proto "github.com/pg-sharding/spqr/pkg/protos"
	"google.golang.org/protobuf/types/known/emptypb"
)

type MetaTransactionServer struct {
	proto.UnimplementedMetaTransactionServiceServer

	impl coordinator.Coordinator
}

func NewMetaTransactionServer(impl coordinator.Coordinator) *MetaTransactionServer {
	return &MetaTransactionServer{
		impl: impl,
	}
}

var _ proto.MetaTransactionServiceServer = &MetaTransactionServer{}

func (mts *MetaTransactionServer) ApplyXRecords(ctx context.Context, request *proto.ApplyXRecordsRequest) (*emptypb.Empty, error) {
	xrecords := models.ConvertMany(request.Records, mtran.XRecordFromProto)
	err := mts.impl.ApplyXRecords(ctx, xrecords)
	return nil, spqrerror.CleanGrpcError(err)
}
