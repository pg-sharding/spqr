package coord

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/models/tasks"
	"github.com/pg-sharding/spqr/pkg/models/topology"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/route"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeTestCert(t *testing.T, certFile, keyFile string, serial int64) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "spqr-coordinator-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
}

func TestClusteredCoordinatorReload(t *testing.T) {
	prevCfg := *config.CoordinatorConfig()
	t.Cleanup(func() { *config.CoordinatorConfig() = prevCfg })

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "coordinator.yaml")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")

	loadCfg := func(password string, withTLS bool) {
		t.Helper()
		body := fmt.Sprintf(`
frontend_rules:
  - usr: user1
    db: spqr-console
    auth_rule:
      auth_method: md5
      password: %s
`, password)
		if withTLS {
			body += fmt.Sprintf(`
frontend_tls:
  sslmode: require
  cert_file: %q
  key_file: %q
`, certFile, keyFile)
		}
		require.NoError(t, os.WriteFile(cfgPath, []byte(body), 0o600))
		_, err := config.LoadCoordinatorCfg(cfgPath)
		require.NoError(t, err)
	}
	password := func(qc *ClusteredCoordinator) string {
		t.Helper()
		rule, err := (*qc.rmgr.Load()).MatchKeyFrontend(*route.NewRouteKey("user1", "spqr-console"))
		require.NoError(t, err)
		return rule.AuthRule.Password
	}
	servedSerial := func(qc *ClusteredCoordinator) int64 {
		t.Helper()
		tlsconfig := qc.tlsconfig.Load()
		require.NotNil(t, tlsconfig)
		require.Len(t, tlsconfig.Certificates, 1)
		cert, err := x509.ParseCertificate(tlsconfig.Certificates[0].Certificate[0])
		require.NoError(t, err)
		return cert.SerialNumber.Int64()
	}

	loadCfg("old", false)
	db, err := qdb.NewMemQDB("")
	require.NoError(t, err)
	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	require.NoError(t, err)
	require.Equal(t, "old", password(qc))
	require.Nil(t, qc.tlsconfig.Load())
	startedAt := qc.lastReload.Load()

	writeTestCert(t, certFile, keyFile, 1)
	loadCfg("new", true)
	require.NoError(t, qc.Reload())
	require.Equal(t, "new", password(qc))
	require.Equal(t, int64(1), servedSerial(qc))
	reloadedAt := qc.lastReload.Load()
	require.NotSame(t, startedAt, reloadedAt)
	require.Equal(t, *reloadedAt, grpcConnMgr{ClusteredCoordinator: qc}.LastReloadTime())

	// Certificate rotation: the config file is the same, only the files it points to change.
	writeTestCert(t, certFile, keyFile, 2)
	require.NoError(t, qc.Reload())
	require.Equal(t, int64(2), servedSerial(qc))

	// Broken TLS files keep the previous TLS config, frontend rules are still applied.
	require.NoError(t, os.Remove(certFile))
	loadCfg("newer", true)
	reloadedAt = qc.lastReload.Load()
	require.Error(t, qc.Reload())
	require.Equal(t, "newer", password(qc))
	require.Equal(t, int64(2), servedSerial(qc))
	require.Same(t, reloadedAt, qc.lastReload.Load())
}

type taskGroupResultQDB struct {
	qdb.XQDB
	droppedTaskGroupLock string
}

func (db *taskGroupResultQDB) DropTaskGroupLock(_ context.Context, id string) error {
	db.droppedTaskGroupLock = id
	return nil
}

func TestClusteredCoordinatorAddDataShardStoresShardMetadata(t *testing.T) {
	db, err := qdb.NewMemQDB("")
	assert.NoError(t, err)

	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	assert.NoError(t, err)

	err = qc.AddDataShard(context.Background(), topology.DataShardFromConfig("sh-bad", &config.Shard{
		RawHosts: []string{"127.0.0.1:1"},
		Type:     config.DataShard,
	}), true, false)
	assert.NoError(t, err)

	sh, err := db.GetShard(context.Background(), "sh-bad")
	assert.NoError(t, err)
	assert.Equal(t, "sh-bad", sh.ID)
}

func TestClusteredCoordinatorSplitUpdatesShardMetadataFirst(t *testing.T) {
	prevCfg := *config.CoordinatorConfig()
	t.Cleanup(func() { *config.CoordinatorConfig() = prevCfg })

	shardData := filepath.Join(t.TempDir(), "shard_data.yaml")
	require.NoError(t, os.WriteFile(shardData, []byte("shards: {}\n"), 0o600))
	config.CoordinatorConfig().UseSPQRGuard = true
	config.CoordinatorConfig().ShardDataCfg = shardData

	ctx := context.Background()
	bound := func(v int64) [][]byte {
		buf := make([]byte, binary.MaxVarintLen64)
		binary.PutVarint(buf, v)
		return [][]byte{buf}
	}

	db, err := qdb.NewMemQDB("")
	require.NoError(t, err)
	require.NoError(t, db.AddShard(ctx, &qdb.Shard{ID: "sh1", RawHosts: []string{"host1"}}))
	stmts, err := db.CreateDistribution(ctx, qdb.NewDistribution("ds1", []string{qdb.ColumnTypeInteger}))
	require.NoError(t, err)
	require.NoError(t, db.ExecNoTransaction(ctx, stmts))
	stmts, err = db.CreateKeyRange(ctx, &qdb.KeyRange{KeyRangeID: "kr1", ShardID: "sh1", DistributionId: "ds1", LowerBound: bound(1)})
	require.NoError(t, err)
	require.NoError(t, db.ExecNoTransaction(ctx, stmts))

	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	require.NoError(t, err)

	req := &kr.SplitKeyRange{Bound: bound(5), SourceID: "kr1", KeyRangeID: "kr2"}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, qc.Split(cancelled, req))
	for range 2 {
		err := qc.Split(ctx, req)
		var spqrErr *spqrerror.SpqrError
		require.ErrorAs(t, err, &spqrErr)
		require.Equal(t, spqrerror.SPQR_METADATA_CORRUPTION, spqrErr.ErrorCode)
		require.ErrorContains(t, err, `shard "sh1" does not exist in shard data config`)
		krs, err := qc.ListAllKeyRanges(ctx)
		require.NoError(t, err)
		require.Len(t, krs, 1)
	}

	// Routers use the plain coordinator, which must not touch the shards.
	require.NoError(t, qc.Coordinator.Split(ctx, req))
	krs, err := qc.ListAllKeyRanges(ctx)
	require.NoError(t, err)
	require.Len(t, krs, 2)
}

func TestAwaitMoveTaskGroupResultUpdatesErrorStatus(t *testing.T) {
	memDB, err := qdb.NewMemQDB("")
	assert.NoError(t, err)
	db := &taskGroupResultQDB{XQDB: memDB}

	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	assert.NoError(t, err)

	taskErr := errors.New("move failed")
	resultCh := make(chan error, 1)
	resultCh <- taskErr

	err = qc.awaitMoveTaskGroupResult(context.Background(), "task-group-id", resultCh)
	assert.ErrorIs(t, err, taskErr)
	assert.Equal(t, "task-group-id", db.droppedTaskGroupLock)

	status, err := memDB.GetTaskGroupStatus(context.Background(), "task-group-id")
	assert.NoError(t, err)
	if assert.NotNil(t, status) {
		assert.Equal(t, string(tasks.TaskGroupError), status.State)
		assert.Equal(t, taskErr.Error(), status.Message)
	}
}

func TestClusteredCoordinatorAddRouter(t *testing.T) {
	ctx := context.Background()

	db, err := qdb.NewMemQDB("")
	require.NoError(t, err)

	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	require.NoError(t, err)

	router := &topology.Router{
		ID:      "router-1",
		Address: "127.0.0.1:6432",
		State:   qdb.OPENED,
	}
	require.NoError(t, qc.AddRouter(ctx, router))

	got, err := db.ListRouters(ctx)
	require.NoError(t, err)
	require.Equal(t, []*qdb.Router{{
		ID:      "router-1",
		Address: "127.0.0.1:6432",
		State:   qdb.OPENED,
	}}, got)
}

type errorAddRouterQDB struct {
	qdb.XQDB
	addRouterErr error
}

func (db *errorAddRouterQDB) AddRouter(
	_ context.Context,
	_ *qdb.Router,
) error {
	return db.addRouterErr
}

func TestClusteredCoordinatorAddRouterError(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("failed to add router")

	memDB, err := qdb.NewMemQDB("")
	require.NoError(t, err)

	db := &errorAddRouterQDB{
		XQDB:         memDB,
		addRouterErr: expectedErr,
	}

	qc, err := NewClusteredCoordinator(nil, db, qdb.DefaultMaxTxnSize)
	require.NoError(t, err)

	router := &topology.Router{
		ID:      "router-1",
		Address: "127.0.0.1:6432",
	}

	err = qc.AddRouter(ctx, router)

	require.ErrorIs(t, err, expectedErr)
}
