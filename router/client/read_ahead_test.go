package client

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestReadAheadCancelsOnClientClose(t *testing.T) {
	backendConn, frontendConn := net.Pipe()
	defer func() { _ = backendConn.Close() }()

	cl := &PsqlClient{be: pgproto3.NewBackend(bufio.NewReader(backendConn), backendConn)}
	ctx := cl.StartReadAhead()
	defer cl.StopReadAhead()

	query := &pgproto3.Query{String: "select 1"}
	encoded, err := query.Encode(nil)
	require.NoError(t, err)

	writeErr := make(chan error, 1)
	go func() {
		_, err := frontendConn.Write(encoded)
		writeErr <- err
	}()

	msg, err := cl.Peek()
	require.NoError(t, err)
	require.Equal(t, query, msg)
	require.NoError(t, <-writeErr)

	require.NoError(t, frontendConn.Close())
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("client close did not cancel the read context")
	}

	msg, err = cl.Receive()
	require.NoError(t, err)
	require.Equal(t, query, msg)

	_, err = cl.Receive()
	require.Error(t, err)
}
