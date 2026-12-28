package provider

import (
	"context"
	"fmt"
	"time"

	"github.com/pg-sharding/spqr/coordinator"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	protos "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"google.golang.org/protobuf/types/known/emptypb"
)

type ShardServer struct {
	protos.UnimplementedShardServiceServer

	impl coordinator.Coordinator
}

func NewShardServer(impl coordinator.Coordinator) *ShardServer {
	return &ShardServer{
		impl: impl,
	}
}

var _ protos.ShardServiceServer = &ShardServer{}

// TODO : unit tests
func (s *ShardServer) AddDataShard(ctx context.Context, request *protos.AddShardRequest) (*emptypb.Empty, error) {
	newShard := request.GetShard()

	shard, err := topology.DataShardFromProto(newShard)
	if err != nil {
		return nil, err
	}
	if err := s.impl.AddDataShard(ctx, shard, request.Force, request.DryRun); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *ShardServer) AlterShard(ctx context.Context, request *protos.AlterShardRequest) (*emptypb.Empty, error) {
	options, err := topology.GenericOptionsFromProto(request.GetOptions())
	if err != nil {
		return nil, err
	}
	err = s.impl.AlterShardOptions(ctx, request.GetId(), options)
	return &emptypb.Empty{}, err
}

func (s *ShardServer) DropShard(ctx context.Context, request *protos.DropShardRequest) (*emptypb.Empty, error) {
	return nil, s.impl.DropShard(ctx, request.Id)
}

func (s *ShardServer) AddWorldShard(_ context.Context, _ *protos.AddWorldShardRequest) (*emptypb.Empty, error) {
	panic("ShardServer.AddWorldShard not implemented")
}

// TODO: remove ShardRequest.
func (s *ShardServer) ListShards(ctx context.Context, _ *emptypb.Empty) (*protos.ListShardsReply, error) {
	shardList, err := s.impl.ListShards(ctx)
	if err != nil {
		return nil, err
	}

	protoShards := make([]*protos.Shard, 0, len(shardList))

	for _, sh := range shardList {
		protoShard, err := topology.DataShardToProto(sh, false)
		if err != nil {
			return nil, err
		}
		protoShards = append(protoShards, protoShard)
	}

	return &protos.ListShardsReply{
		Shards: protoShards,
	}, nil
}

// TODO : unit tests
func (s *ShardServer) GetShard(ctx context.Context, shardRequest *protos.ShardRequest) (*protos.ShardReply, error) {
	sh, err := s.impl.GetShard(ctx, shardRequest.Id)
	if err != nil {
		return nil, err
	}

	protoShard, err := topology.DataShardToProto(sh, false)
	if err != nil {
		return nil, err
	}
	return &protos.ShardReply{
		Shard: protoShard,
	}, nil
}

type CoordShardInfo struct {
	underlying *protos.BackendConnectionsInfo
	router     string
}

// ServerLifetime implements [shard.ShardHostCtl].
func (c *CoordShardInfo) ServerLifetime() time.Duration {
	return time.Duration(0)
}

// Cancel implements [shard.ShardHostCtl].
func (c *CoordShardInfo) Cancel() error {
	return fmt.Errorf("unimplemented")
}

// CreatedAt implements shard.ShardHostCtl.
func (c *CoordShardInfo) CreatedAt() time.Time {
	return time.Now()
}

// MarkStale implements shard.ShardHostCtl.
func (c *CoordShardInfo) MarkStale() {
	/* noop */
}

func (c *CoordShardInfo) IsStale() bool {
	return false
}

// DataPending implements shard.Shardinfo.
func (c *CoordShardInfo) DataPending() bool {
	panic("CoordShardInfo.DataPending not implemented")
}

// Pid implements shard.Shardinfo.
func (c *CoordShardInfo) Pid() uint32 {
	return 0
}

// Pid implements shard.Shardinfo.
func (c *CoordShardInfo) SourcePort() uint32 {
	return 0
}

// ListPreparedStatements implements shard.Shardinfo.
func (c *CoordShardInfo) ListPreparedStatements() []shard.PreparedStatementsMgrDescriptor {
	return nil
}

func NewCoordShardInfo(conn *protos.BackendConnectionsInfo, router string) shard.ShardHostCtl {
	return &CoordShardInfo{
		underlying: conn,
		router:     router,
	}
}

func (c *CoordShardInfo) DB() string {
	return c.underlying.Dbname
}

func (c *CoordShardInfo) Router() string {
	return c.router
}

func (c *CoordShardInfo) Usr() string {
	return c.underlying.Dbname
}

func (c *CoordShardInfo) InstanceHostname() string {
	return c.underlying.Hostname
}

func (c *CoordShardInfo) ID() uint {
	return uint(c.underlying.BackendConnectionId)
}

func (c *CoordShardInfo) ShardKeyName() string {
	return c.underlying.ShardKeyName
}

func (c *CoordShardInfo) Sync() int64 {
	return c.underlying.Sync
}

func (c *CoordShardInfo) TxServed() int64 {
	return c.underlying.TxServed
}

func (c *CoordShardInfo) TxStatus() txstatus.TXStatus {
	return txstatus.TXStatus(c.underlying.TxStatus)
}

func (c *CoordShardInfo) IsAlive() *bool {
	return c.underlying.IsAlive
}

func (c *CoordShardInfo) OwnerClientID() uint64 {
	return c.underlying.OwnerClientId
}
