//go:build xproto || all

package prep_stmt_test

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestDistributedSelectForNoKeyUpdate(t *testing.T) {
	thisIsSPQRSpecificTest(t)

	first := upsertBenchConnect(t, false)
	second := upsertBenchConnect(t, false)
	upsertBenchExec(t, first, "INSERT INTO t2 (id) VALUES (9), (19)")
	defer upsertBenchExec(t, first, "DELETE FROM t2 WHERE id IN (9, 19)")

	upsertBenchExec(t, first, "BEGIN")
	upsertBenchExec(t, second, "BEGIN")
	defer upsertBenchExec(t, second, "ROLLBACK")
	upsertBenchExec(t, first, "SELECT id FROM t2 WHERE id = 9 FOR NO KEY UPDATE")
	upsertBenchExec(t, first, "SELECT set_config('lock_timeout', '3s', true) FROM t2 WHERE id = 19")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lock := func(conn *pgx.Conn, a, b string) *pgconn.Result {
		return conn.PgConn().ExecParams(ctx,
			"SELECT id FROM t2 WHERE id IN ($1, $2) ORDER BY id FOR NO KEY UPDATE",
			[][]byte{[]byte(a), []byte(b)}, nil, nil, nil).Read()
	}
	check := func(res *pgconn.Result) {
		t.Helper()
		require.NoError(t, res.Err)
		require.ElementsMatch(t, [][][]byte{{[]byte("9")}, {[]byte("19")}}, res.Rows)
	}

	done := make(chan *pgconn.Result, 1)
	go func() { done <- lock(second, "19", "9") }()
	defer func() {
		upsertBenchExec(t, first, "ROLLBACK")
		check(<-done)
	}()

	// While the second transaction waits on sh1, it must not already hold the row on sh2.
	require.Eventually(t, func() bool {
		var blocked bool
		err := first.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
		) /* __spqr__execute_on: sh1 */`).Scan(&blocked)
		return err == nil && blocked
	}, 5*time.Second, 10*time.Millisecond)
	check(lock(first, "9", "19"))
}

// BenchmarkDistributedUpsert runs concurrent extended-protocol upsert queries on four shards.
func BenchmarkDistributedUpsert(b *testing.B) {
	if isPurePGTesting() {
		b.Skip("requires the four-shard xproto environment")
	}

	admin := upsertBenchConnect(b, true)
	control := upsertBenchConnect(b, false)
	table := fmt.Sprintf("xproto_upsert_%x", time.Now().UnixNano())
	distribution := table + "_ds"

	upsertBenchExec(b, admin, "CREATE DISTRIBUTION "+distribution+" COLUMN TYPES integer")
	b.Cleanup(func() {
		upsertBenchExec(b, admin, "DROP DISTRIBUTION "+distribution+" CASCADE")
	})
	// Create upper ranges first: a new range extends to the next existing bound.
	bounds := []int{0, 11, 1000, 2000}
	for i := len(bounds) - 1; i >= 0; i-- {
		upsertBenchExec(b, admin, fmt.Sprintf(
			"CREATE KEY RANGE %s_kr%d FROM %d ROUTE TO sh%d FOR DISTRIBUTION %s",
			table, i, bounds[i], i+1, distribution))
	}
	upsertBenchExec(b, admin, "CREATE RELATION "+table+" (id) IN "+distribution)
	upsertBenchExec(b, control, "CREATE TABLE "+table+" (id integer PRIMARY KEY, updates bigint NOT NULL)")
	b.Cleanup(func() {
		upsertBenchExec(b, control, "DROP TABLE "+table)
	})

	for _, linearize := range []bool{false, true} {
		name := "Auto"
		if linearize {
			name = "Forced"
		}
		b.Run("Extended/"+name, func(b *testing.B) {
			benchmarkDistributedUpsert(b, control, table, linearize)
		})
	}
}

func benchmarkDistributedUpsert(b *testing.B, control *pgx.Conn, table string, linearize bool) {
	b.StopTimer()
	upsertBenchExec(b, control, "TRUNCATE "+table)
	upsertBenchExec(b, control, "INSERT INTO "+table+" (id, updates) VALUES (1, 0), (12, 0), (1001, 0), (2001, 0)")

	// Rotate the key order across clients and iterations. INSERT SELECT reads
	// each shard's local key and needs no multi-VALUES rewriting in extended
	// protocol. One key per shard avoids intra-shard row-order deadlocks.
	keys := []int{1, 12, 1001, 2001}
	parameters := make([][][]byte, len(keys))
	for offset := range keys {
		parameters[offset] = make([][]byte, len(keys))
		for i := range keys {
			parameters[offset][i] = []byte(strconv.Itoa(keys[(i+offset)%len(keys)]))
		}
	}
	parameterized := fmt.Sprintf(
		"INSERT INTO %s (id, updates) SELECT id, 1 FROM %s WHERE id IN ($1, $2, $3, $4) "+
			"ON CONFLICT (id) DO UPDATE SET updates = %s.updates + 1", table, table, table)

	clients := make([]*pgx.Conn, min(8, b.N))
	for i := range clients {
		clients[i] = upsertBenchConnect(b, false)
		upsertBenchExec(b, clients[i], fmt.Sprintf("SET __spqr__.linearize_dispatch TO %t", linearize))
	}

	ctx := context.Background()
	var workers sync.WaitGroup
	b.ResetTimer()
	b.StartTimer()
	for worker, conn := range clients {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for iteration := worker; iteration < b.N; iteration += len(clients) {
				offset := (iteration/len(clients) + worker) % len(keys)
				_, err := conn.PgConn().ExecParams(ctx, parameterized,
					parameters[offset], nil, nil, nil).Close()
				if err != nil {
					b.Errorf("client %d, operation %d: %v", worker, iteration, err)
					return
				}
			}
		}()
	}
	workers.Wait()
	b.StopTimer()
	if b.Failed() {
		return
	}

	rows, err := control.Query(ctx, "SELECT id, updates FROM "+table+" ORDER BY id")
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id int
		var updates int64
		if err := rows.Scan(&id, &updates); err != nil {
			b.Fatal(err)
		}
		if count >= len(keys) || id != keys[count] || updates != int64(b.N) {
			b.Fatalf("unexpected row (%d, %d): want keys %v with %d updates each", id, updates, keys, b.N)
		}
		count++
	}
	if rows.Err() != nil || count != len(keys) {
		b.Fatalf("expected %d rows, got %d: %v", len(keys), count, rows.Err())
	}
}

func BenchmarkDistributedBatchInsert(b *testing.B) {
	if isPurePGTesting() {
		b.Skip("requires the xproto sharding environment")
	}
	b.StopTimer()
	admin := upsertBenchConnect(b, true)
	control := upsertBenchConnect(b, false)
	table := fmt.Sprintf("xproto_batch_%x", time.Now().UnixNano())
	upsertBenchExec(b, admin, "CREATE RELATION "+table+" (shard_key) IN ds1")
	upsertBenchExec(b, control, "CREATE TABLE "+table+" (shard_key integer, id integer, PRIMARY KEY (shard_key, id))")
	b.Cleanup(func() {
		upsertBenchExec(b, control, "DROP TABLE "+table)
		upsertBenchExec(b, admin, "ALTER DISTRIBUTION ds1 DETACH RELATION "+table)
	})

	clients := make([]*pgx.Conn, min(8, b.N))
	for i := range clients {
		clients[i] = upsertBenchConnect(b, false)
	}
	ctx := context.Background()
	var workers sync.WaitGroup
	b.ResetTimer()
	b.StartTimer()
	for worker, conn := range clients {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for iteration := worker; iteration < b.N; iteration += len(clients) {
				// Clients contend on the same fresh key on both shards.
				key := iteration / len(clients)
				query := fmt.Sprintf("INSERT INTO %s (shard_key, id) VALUES (1, %d), (12, %d) ON CONFLICT DO NOTHING /* client %d */", table, key, key, worker)
				if _, err := conn.Exec(ctx, query); err != nil {
					b.Errorf("client %d, operation %d: %v", worker, iteration, err)
					return
				}
			}
		}()
	}
	workers.Wait()
	b.StopTimer()
}

func BenchmarkReferenceRelationModify(b *testing.B) {
	if isPurePGTesting() {
		b.Skip("requires the xproto sharding environment")
	}
	admin := upsertBenchConnect(b, true)
	control := upsertBenchConnect(b, false)
	table := fmt.Sprintf("xproto_ref_modify_%x", time.Now().UnixNano())
	upsertBenchExec(b, admin, "CREATE REFERENCE RELATION "+table+" ON sh1, sh2")
	upsertBenchExec(b, control, "CREATE TABLE "+table+" (id integer PRIMARY KEY, value integer DEFAULT 0)")
	b.Cleanup(func() {
		upsertBenchExec(b, control, "DROP TABLE "+table)
		upsertBenchExec(b, admin, "DROP REFERENCE RELATION "+table)
	})

	for _, operation := range []string{"Insert", "Update", "Delete"} {
		b.Run(operation, func(b *testing.B) {
			b.StopTimer()
			upsertBenchExec(b, control, "TRUNCATE "+table)
			clients := make([]*pgx.Conn, min(8, b.N))
			for i := range clients {
				clients[i] = upsertBenchConnect(b, false)
			}
			if operation != "Insert" {
				values := make([]string, (b.N-1)/len(clients)+1)
				for key := range values {
					values[key] = fmt.Sprintf("(%d)", key)
				}
				upsertBenchExec(b, control, "INSERT INTO "+table+" (id) VALUES "+strings.Join(values, ","))
			}

			ctx := context.Background()
			var workers sync.WaitGroup
			b.ResetTimer()
			b.StartTimer()
			for worker, conn := range clients {
				workers.Add(1)
				go func() {
					defer workers.Done()
					for iteration := worker; iteration < b.N; iteration += len(clients) {
						key := iteration / len(clients)
						var query string
						switch operation {
						case "Insert":
							query = fmt.Sprintf("INSERT INTO %s (id) VALUES (%d) ON CONFLICT DO NOTHING", table, key)
						case "Update":
							query = fmt.Sprintf("UPDATE %s SET value = value + 1 WHERE id = %d", table, key)
						case "Delete":
							query = fmt.Sprintf("DELETE FROM %s WHERE id = %d", table, key)
						}
						query += fmt.Sprintf(" /* client %d */", worker)
						if _, err := conn.Exec(ctx, query); err != nil {
							b.Errorf("client %d, operation %d: %v", worker, iteration, err)
							return
						}
					}
				}()
			}
			workers.Wait()
			b.StopTimer()
		})
	}
}

func upsertBenchConnect(b testing.TB, admin bool) *pgx.Conn {
	b.Helper()
	host, port := os.Getenv("POSTGRES_HOST"), os.Getenv("POSTGRES_PORT")
	if host == "" {
		host = "::1"
	}
	if port == "" {
		port = "6432"
	}
	params := getConnectionParams()
	if admin {
		params["user"], params["database"] = "spqr-console", "spqr-console"
	}
	dsn := url.URL{
		Scheme: "postgres", Host: net.JoinHostPort(host, port),
		User: url.UserPassword(params["user"], params["password"]), Path: "/" + params["database"],
		RawQuery: "sslmode=disable",
	}
	cfg, err := pgx.ParseConfig(dsn.String())
	if err != nil {
		b.Fatal(err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	ctx := context.Background()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_ = conn.Close(ctx)
	})
	if !admin {
		upsertBenchExec(b, conn, "SET __spqr__.engine_v2 TO true")
	}
	return conn
}

func upsertBenchExec(b testing.TB, conn *pgx.Conn, query string) {
	b.Helper()
	if _, err := conn.Exec(context.Background(), query); err != nil {
		b.Fatalf("%s: %v", query, err)
	}
}
