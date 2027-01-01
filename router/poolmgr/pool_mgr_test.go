package poolmgr_test

import (
	"testing"

	"github.com/pg-sharding/spqr/pkg/models/kr"
	mockcl "github.com/pg-sharding/spqr/router/mock/client"
	"github.com/pg-sharding/spqr/router/poolmgr"
	"github.com/pg-sharding/spqr/router/server"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestUnrouteWithoutAllocatedShardSkipsServerCleanup(t *testing.T) {
	ctrl := gomock.NewController(t)

	cl := mockcl.NewMockRouterClient(ctrl)
	srv := server.NewShardServer(nil)

	cl.EXPECT().Server().Return(srv)
	cl.EXPECT().Unroute().Return(nil)

	err := poolmgr.UnrouteCommon(nil, cl, []kr.ShardKey{{Name: "sh1"}})
	require.NoError(t, err)
}
