//go:build !linux

package relay

import (
	"context"
	"net"
)

func watchDisconnect(net.Conn) (context.Context, func(), error) {
	return context.Background(), nil, nil
}
