package app

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	protos "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/qdb"
	rgrpc "github.com/pg-sharding/spqr/router/grpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestRouterGRPCPreservesShardError(t *testing.T) {
	db, err := qdb.NewMemQDB("")
	require.NoError(t, err)
	mgr := coord.NewCoordinator(db, db, 0)

	options, err := (&App{}).grpcOptions()
	require.NoError(t, err)
	server := grpc.NewServer(options...)
	rgrpc.Register(server, nil, &mgr, nil)
	t.Cleanup(server.Stop)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()

	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = protos.NewShardServiceClient(conn).GetShard(ctx, &protos.ShardRequest{Id: "missing"})
	var shardErr *spqrerror.SpqrError
	require.ErrorAs(t, spqrerror.CleanGrpcError(err), &shardErr)
	require.Equal(t, spqrerror.SPQR_NO_DATASHARD, shardErr.ErrorCode)
	require.Equal(t, spqrerror.ShardNotFound("missing").ErrHint, shardErr.ErrHint)
}
