package relay

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/pg-sharding/spqr/pkg/spqrlog"
)

var (
	disconnectSessions sync.Map
	disconnectID       atomic.Uint64
	disconnectPoller   = sync.OnceValues(func() (int, error) {
		fd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
		if err == nil {
			go pollDisconnects(fd)
		}
		return fd, err
	})
)

func pollDisconnects(fd int) {
	var events [64]syscall.EpollEvent
	for {
		n, err := syscall.EpollWait(fd, events[:], -1)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			spqrlog.Zero.Error().Err(err).Msg("waiting for client disconnects")
			return
		}
		for _, ev := range events[:n] {
			id := uint64(uint32(ev.Pad))<<32 | uint64(uint32(ev.Fd))
			if cancel, ok := disconnectSessions.LoadAndDelete(id); ok {
				cancel.(context.CancelFunc)()
			}
		}
	}
}

func watchDisconnect(c net.Conn) (context.Context, func(), error) {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return context.Background(), nil, nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil, nil, err
	}
	epfd, err := disconnectPoller()
	if err != nil {
		return nil, nil, err
	}

	// A queued event can outlive the socket and its fd can be reused.
	id := disconnectID.Add(1)
	ctx, cancel := context.WithCancel(context.Background())
	disconnectSessions.Store(id, cancel)
	var addErr error
	err = raw.Control(func(fd uintptr) {
		ev := syscall.EpollEvent{Events: syscall.EPOLLRDHUP | syscall.EPOLLONESHOT, Fd: int32(id), Pad: int32(id >> 32)}
		addErr = syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, int(fd), &ev)
	})
	if err := errors.Join(err, addErr); err != nil {
		disconnectSessions.Delete(id)
		cancel()
		return nil, nil, err
	}
	return ctx, func() {
		disconnectSessions.Delete(id)
		_ = raw.Control(func(fd uintptr) {
			_ = syscall.EpollCtl(epfd, syscall.EPOLL_CTL_DEL, int(fd), nil)
		})
		cancel()
	}, nil
}
