//go:build !linux

package datashard

import (
	"testing"

	mockinst "github.com/pg-sharding/spqr/pkg/mock/conn"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

func TestBackendAliveUnknown(t *testing.T) {
	ins := mockinst.NewMockDBInstance(gomock.NewController(t))
	ins.EXPECT().Conn().Return(nil).AnyTimes()
	sh := &Conn{dedicated: ins}
	assert.Nil(t, sh.IsAlive())
}
