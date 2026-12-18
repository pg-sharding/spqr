package main

import (
	"context"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	clustered_coord "github.com/pg-sharding/spqr/coordinator/pkg"
	"github.com/pg-sharding/spqr/pkg"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/coord"
	"github.com/pg-sharding/spqr/pkg/datatransfers"
	"github.com/pg-sharding/spqr/pkg/grpccreds"
	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/rrelation"
	"github.com/pg-sharding/spqr/pkg/models/tasks"
	protos "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

var (
	shardDataFilePath  string
	qdbAddrs           []string
	coordAddr          string
	coordinatorCfgPath string
	stateFilePath      string
	tableSampleSize    float64
	keyRangeId         string
	dryRun             bool
	routerHost         string
	routerPort         string
	routerUser         string
	routerDatabase     string
	routerPassword     string
	simpleProtocol     bool
	preparedTxMaxAge   time.Duration

	rootCmd = &cobra.Command{
		Use:   "spqr-monitor command args...",
		Short: "tools for monitoring key ranges & tasks during transfers",
		CompletionOptions: cobra.CompletionOptions{
			DisableDefaultCmd: true,
		},
		Version:       pkg.SpqrVersionRevision,
		SilenceUsage:  false,
		SilenceErrors: false,
	}

	checkCmd = &cobra.Command{
		Use:   "check --shard-data `path-to-shard-data config` --etcd-addr `address of etcd database`... --file `result file` --tablesample-size 1 [--host localhost --port 6432 --user `username` --database `dbname` --password `password`]",
		Short: "run check iteration",
		Run: func(_ *cobra.Command, _ []string) {
			if f, err := os.Open(stateFilePath); err == nil {
				_ = f.Close()
				_, _ = fmt.Printf("2;corruption found, check \"%s\" file\n", stateFilePath)
				return
			}
			ctx := context.Background()
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				_, _ = fmt.Println("2;could not connect to QDB")
				return
			}
			c, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				_, _ = fmt.Println("2;could not create coordinator")
				return
			}
			shardData, err := datatransfers.GetShardsData(ctx, c)
			if err != nil {
				_, _ = fmt.Println("2;could not get shards data")
				return
			}
			if len(shardData) == 0 {
				_, _ = fmt.Printf("0;no shards in shard data, exiting...\n")
				return
			}
			for id, shardConf := range shardData {
				if shardConf.User == "" && routerUser == "" {
					_, _ = fmt.Printf("0;no credentials found for shard \"%s\" in shard data file, skipping...\n", id)
					return
				}
			}
			keyRangeByShardMap, dsMap, err := getQDBData(context.Background(), db, shardData)
			if err != nil {
				_, _ = fmt.Println("2;error getting data from QDB")
				return
			}
			for id, shardConf := range shardData {
				keyRangeMap, ok := keyRangeByShardMap[id]
				if !ok {
					continue
				}
				vals, relName, err := checkShard(context.Background(), id, shardConf, keyRangeMap, dsMap, tableSampleSize)
				if err != nil {
					_, _ = fmt.Printf("2;error running check on shard \"%s\": %s\n", id, err)
					return
				}
				if vals != nil {
					f, err := os.OpenFile(stateFilePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
					if err != nil {
						_, _ = fmt.Printf("2;failed to open state file: %s\n", err)
						return
					}
					if _, err := fmt.Fprintf(f, "Corruption found: row %v, rel \"%s\" shard \"%s\"\n", vals, relName, id); err != nil {
						_, _ = fmt.Printf("2;failed to write into state file: %s", err)
						return
					}
					_, _ = fmt.Printf("2;corruption found, check \"%s\" file\n", stateFilePath)
					return
				}
			}
			fmt.Println("0;OK")
		},
	}
	check2PCCmd = &cobra.Command{
		Use:   "check-2pc",
		Short: "report prepared transactions older than the configured maximum age",
		RunE: func(_ *cobra.Command, _ []string) error {
			if preparedTxMaxAge < 0 {
				return fmt.Errorf("--max-age must not be negative")
			}
			ctx := context.TODO()
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				return fmt.Errorf("could not connect to QDB: %w", err)
			}
			c, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				return err
			}
			shardData, err := datatransfers.GetShardsData(ctx, c)
			if len(shardData) == 0 {
				_, _ = fmt.Printf("0;no shards in shard data, exiting...\n")
				return err
			}

			stuckTxs, err := findStuckPreparedTxs(context.Background(), shardData, preparedTxMaxAge)
			if err != nil {
				return err
			}
			if len(stuckTxs) == 0 {
				fmt.Println("0;OK")
				return nil
			}

			fmt.Printf("2;stuck 2PC transactions older than %s found:\n", preparedTxMaxAge)
			for _, tx := range stuckTxs {
				fmt.Printf("shard %q: gid %q, prepared %s, age %s\n",
					tx.shard, tx.gid, tx.prepared.Format(time.RFC3339), tx.age.Round(time.Second))
			}
			return nil
		},
	}
	recoverKeyRangesCmd = &cobra.Command{
		Use:   "recover --shard-data `path-to-shard-data config` --etcd-addr `address of etcd database`... [--dry-run]",
		Short: "run locked key range recovery iteration",
		RunE: func(_ *cobra.Command, _ []string) error {
			ctx := context.TODO()
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				return fmt.Errorf("could not connect to QDB: %w", err)
			}
			c, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				return err
			}
			shardData, err := datatransfers.GetShardsData(ctx, c)
			if len(shardData) == 0 {
				_, _ = fmt.Printf("0;no shards in shard data, exiting...\n")
				return err
			}
			failedTaskGroups, err := getFailedTaskGroups(ctx, db)
			if err != nil {
				return fmt.Errorf("could not get failed task groups: %w", err)
			}
			lockedDbKeyRanges, err := getTaskGroupsWithLockedKeyRanges(ctx, db, failedTaskGroups)
			if err != nil {
				return fmt.Errorf("could not get locked key ranges: %w", err)
			}
			dsMap := map[string]*distributions.Distribution{}
			lockedKeyRanges := map[string]*kr.KeyRange{}
			for id, keyRangeDb := range lockedDbKeyRanges {
				ds, ok := dsMap[keyRangeDb.DistributionId]
				if !ok {
					dsDb, err := db.GetDistribution(ctx, keyRangeDb.DistributionId)
					if err != nil {
						return fmt.Errorf("could not get distribution: %w", err)
					}
					ds = distributions.DistributionFromDB(dsDb)
					dsMap[dsDb.ID] = ds
				}
				keyRange, err := kr.KeyRangeFromDB(keyRangeDb, ds.ColTypes)
				if err != nil {
					return fmt.Errorf("error converting key range: %w", err)
				}
				lockedKeyRanges[id] = keyRange
			}
			if coordinatorCfgPath != "" {
				if _, err := config.LoadCoordinatorCfg(coordinatorCfgPath); err != nil {
					return fmt.Errorf("failed to load coordinator config: %w", err)
				}
			}
			dialOption, err := grpccreds.DialOption(config.CoordinatorConfig().ClientTLS)
			if err != nil {
				return fmt.Errorf("init coordinator gRPC TLS: %w", err)
			}
			conn, err := grpc.NewClient(coordAddr, dialOption)
			if err != nil {
				return err
			}
			keyRangeService := protos.NewKeyRangeServiceClient(conn)
			for taskGroupId, keyRange := range lockedKeyRanges {
				if err := processKeyRange(ctx, db, keyRangeService, taskGroupId, keyRange, shardData, dsMap, dryRun); err != nil {
					return err
				}
			}
			return nil
		},
	}
	verifyKeyRangeCmd = &cobra.Command{
		Use:          "verify --shard-data `path-to-shard-data config` --etcd-addr `address of etcd database`... --key-range key_range_id",
		Short:        "verify key range for unlock",
		SilenceUsage: true,
		RunE: func(_ *cobra.Command, _ []string) error {
			ctx := context.Background()
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				return fmt.Errorf("could not connect to QDB: %w", err)
			}
			c, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				return err
			}
			shardData, err := datatransfers.GetShardsData(ctx, c)
			if len(shardData) == 0 {
				return err
			}
			keyRange, err := c.GetKeyRange(ctx, keyRangeId)
			if err != nil {
				return err
			}
			ds, err := c.GetDistribution(ctx, keyRange.Distribution)
			if err != nil {
				return err
			}
			moveTasks, err := c.ListMoveTasks(ctx)
			if err != nil {
				return err
			}

			var shardToConn *config.ShardConnect
			var shardFromConn *config.ShardConnect
			for _, moveTask := range moveTasks {
				if moveTask.KridTemp == keyRangeId {
					taskGroup, err := c.GetMoveTaskGroup(ctx, moveTask.TaskGroupID)
					if err != nil {
						return err
					}
					var ok bool
					shardFromConn, ok = shardData[keyRange.ShardID]
					if !ok {
						return fmt.Errorf("source key range \"%s\" not found in shard_data config", taskGroup.KridFrom)
					}
					shardToConn, ok = shardData[taskGroup.ShardToID]
					if !ok {
						return fmt.Errorf("destination key range \"%s\" not found in shard_data config", taskGroup.KridFrom)
					}
				}
			}

			if shardToConn == nil {
				return fmt.Errorf("key range \"%s\" does not belong to any move task", keyRangeId)
			}
			if err := checkUnlockKeyRange(ctx, db, keyRange, ds, shardToConn, shardFromConn); err != nil {
				return err
			}
			log.Printf("key range \"%s\" is safe to unlock\n", keyRangeId)
			return nil
		},
	}
	checkMigrationsCmd = &cobra.Command{
		Use:   "check-migrations --shard-data `path-to-shard-data config` --etcd-addr `address of etcd database` --file `result file`",
		Short: "check if schema matches on shards",
		Run: func(_ *cobra.Command, _ []string) {
			if f, err := os.Open(stateFilePath); err == nil {
				_ = f.Close()
				_, _ = fmt.Printf("2;schema diverges on shards, check \"%s\" file\n", stateFilePath)
				return
			}
			ctx := context.Background()
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				_, _ = fmt.Printf("2;could not connect to QDB: %v", err)
				return
			}
			c, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				_, _ = fmt.Println("2;could not create coordinator")
				return
			}
			shardData, err := datatransfers.GetShardsData(ctx, c)
			if err != nil {
				_, _ = fmt.Println("2;could not get shards data")
				return
			}
			if len(shardData) == 0 {
				_, _ = fmt.Printf("0;no shards in shard data, exiting...\n")
				return
			}

			dss, err := c.ListDistributions(ctx)
			if err != nil {
				_, _ = fmt.Printf("2;could not list distributions: %v", err)
				return
			}
			relations := map[string]*rfqn.RelationFQN{}
			relNames := make([]string, 0, len(relations))
			for _, d := range dss {
				for _, rel := range d.ListRelations() {
					key := strings.ToLower(rel.Relation.GetSchema() + "." + rel.Relation.RelationName)
					relations[key] = rel.Relation
					relNames = append(relNames, key)
				}
			}

			query := `SELECT n.nspname, c.relname, a.attname
					FROM pg_attribute a
					JOIN pg_class c ON c.oid=a.attrelid
					JOIN pg_namespace n ON n.oid=c.relnamespace
					WHERE lower(n.nspname || '.' || c.relname) = ANY($1)
						AND a.attnum > 0
						AND NOT a.attisdropped`

			shardColumns := map[string]map[string]map[string]struct{}{}
			shardIDs := make([]string, 0, len(shardData))
			for id, shardConf := range shardData {
				shardIDs = append(shardIDs, id)

				if err := func() error {
					var conn *pgx.Conn
					var err error
					if routerHost != "" {
						conn, err = connectRouter(ctx, "prefer-standby", shardConf)
					} else {
						conn, err = connectWithTSA(ctx, shardConf, "prefer-standby")
					}
					if err != nil {
						_, _ = fmt.Printf("2;could not connect to shard \"%s\": %v", id, err)
						return err
					}
					defer func() { _ = conn.Close(ctx) }()

					if routerHost != "" {
						if _, err := conn.Exec(ctx, fmt.Sprintf("SET __spqr__execute_on TO \"%s\"", id)); err != nil {
							_, _ = fmt.Printf("2;could not set execute on to \"%s\": %v", id, err)
							return err
						}
					}

					rows, err := conn.Query(ctx, query, relNames)
					if err != nil {
						_, _ = fmt.Printf("2;could not get schema on shard \"%s\": %v", id, err)
						return err
					}
					defer rows.Close()

					tables := map[string]map[string]struct{}{}
					for rows.Next() {
						var schema, rel, column string
						if err := rows.Scan(&schema, &rel, &column); err != nil {
							_, _ = fmt.Printf("2;could not get schema on shard \"%s\": %v", id, err)
							return err
						}
						key := strings.ToLower(schema + "." + rel)
						if _, ok := tables[key]; !ok {
							tables[key] = map[string]struct{}{}
						}
						tables[key][column] = struct{}{}
					}
					if rows.Err() != nil {
						_, _ = fmt.Printf("2;could not get schema on shard \"%s\": %v", id, rows.Err())
						return rows.Err()
					}
					shardColumns[id] = tables
					return nil
				}(); err != nil {
					return
				}
			}

			sort.Strings(relNames)
			sort.Strings(shardIDs)

			issues := map[string][]string{}
			for _, relationKey := range relNames {
				rfqn := relations[relationKey]

				setCounts := map[string]int{}
				sets := map[string]map[string]struct{}{}
				for shardId := range shardData {
					cols, ok := shardColumns[shardId][relationKey]
					if !ok {
						continue
					}
					canonical := canonicalColumns(cols)
					setCounts[canonical]++
					sets[canonical] = cols
				}

				target := sets[pickMajority(setCounts)]
				for _, id := range shardIDs {
					shardIssues := []string{}
					cols, ok := shardColumns[id][relationKey]
					if !ok {
						shardIssues = append(shardIssues, fmt.Sprintf("- table \"%s\" is absent", rfqn.String()))
					} else {
						for col := range target {
							if _, ok := cols[col]; !ok {
								shardIssues = append(shardIssues, fmt.Sprintf("- column \"%s.%s\" in \"%s\" is absent", rfqn.GetSchema(), col, rfqn.String()))
							}
						}
						for col := range cols {
							if _, ok := target[col]; !ok {
								shardIssues = append(shardIssues, fmt.Sprintf("- column \"%s.%s\" in \"%s\" is extra", rfqn.GetSchema(), col, rfqn.String()))
							}
						}
					}

					if len(shardIssues) > 0 {
						if _, ok := issues[id]; !ok {
							issues[id] = []string{}
						}
						issues[id] = append(issues[id], shardIssues...)
					}
				}
			}

			var f *os.File
			ids := slices.Sorted(maps.Keys(shardData))

			for _, id := range ids {
				msgs, ok := issues[id]
				if !ok || len(msgs) == 0 {
					continue
				}

				if f == nil {
					f, err = os.OpenFile(stateFilePath, os.O_CREATE|os.O_RDWR, 0644)
					if err != nil {
						_, _ = fmt.Println("2;failed to open state file")
						return
					}
					defer func() { _ = f.Close() }()
				}
				_, _ = fmt.Fprintf(f, "%s:\n", id)
				for _, msg := range msgs {
					_, _ = fmt.Fprintln(f, msg)
				}
			}

			if len(issues) == 0 {
				_, _ = fmt.Println("0;OK")
			} else {
				_, _ = fmt.Printf("2;schema diverges, check \"%s\" file\n", stateFilePath)
			}
		},
	}
	checkRefCmd = &cobra.Command{
		Use:   "check-ref --shard-data `path-to-shard-data config` --etcd-addr `address of etcd database`... --coordinator-config  `path to coordinator config` [--host localhost --port 6432 --user `username` --database `dbname` --password `password`]",
		Short: "run check iteration on reference relations",
		Run: func(_ *cobra.Command, _ []string) {
			if _, err := config.LoadCoordinatorCfg(coordinatorCfgPath); err != nil {
				_, _ = fmt.Printf("2;error loading coordinator config: %s", err)
				return
			}
			db, err := qdb.NewEtcdQDB(qdbAddrs, 0)
			if err != nil {
				_, _ = fmt.Println("2;could not connect to QDB")
				return
			}
			coord, err := clustered_coord.NewClusteredCoordinator(nil, db, 128)
			if err != nil {
				_, _ = fmt.Println("2;could not create coordinator")
				return
			}
			shardData, err := datatransfers.GetShardsData(context.TODO(), coord)
			if err != nil {
				_, _ = fmt.Println("2;could not get shards data")
				return
			}
			if len(shardData) == 0 {
				_, _ = fmt.Printf("0;no shards in shard data, exiting...\n")
				return
			}
			for id, shardConf := range shardData {
				if shardConf.User == "" && routerUser == "" {
					_, _ = fmt.Printf("0;no credentials found for shard \"%s\" in shard data file, skipping...\n", id)
					return
				}
			}
			relsDB, err := db.ListReferenceRelations(context.Background())
			if err != nil {
				_, _ = fmt.Println("2;could not list reference relations from QDB")
				return
			}
			rels := make([]*rrelation.ReferenceRelation, len(relsDB))
			for i := range relsDB {
				rels[i] = rrelation.RefRelationFromDB(relsDB[i])
			}
			baseShardId := slices.Sorted(maps.Keys(shardData))[0]
			for id := range shardData {
				if id == baseShardId {
					continue
				}
				err := checkRefOnShard(context.Background(), id, shardData, rels, baseShardId)
				if err != nil {
					_, _ = fmt.Printf("2;error running check on shard \"%s\": %s\n", id, err)
					return
				}
			}
			fmt.Println("0;OK")
		},
	}
)

func init() {
	checkCmd.Flags().StringVar(&stateFilePath, "file", "", "result file path")
	checkCmd.Flags().Float64Var(&tableSampleSize, "tablesample-size", 0.01, "query table sample size in percents")
	checkCmd.Flags().StringVar(&routerHost, "host", "", "router hostname")
	checkCmd.Flags().StringVar(&routerPort, "port", "6432", "router port")
	checkCmd.Flags().StringVar(&routerUser, "user", "", "router username")
	checkCmd.Flags().StringVar(&routerDatabase, "database", "", "router database")
	checkCmd.Flags().StringVar(&routerPassword, "password", "", "router password")
	checkCmd.Flags().BoolVar(&simpleProtocol, "simple-protocol", true, "use simple protocol in queries")

	check2PCCmd.Flags().DurationVar(&preparedTxMaxAge, "max-age", 5*time.Minute, "maximum age of a prepared transaction before it is reported")
	check2PCCmd.Flags().StringVar(&routerHost, "host", "", "router hostname")
	check2PCCmd.Flags().StringVar(&routerPort, "port", "6432", "router port")
	check2PCCmd.Flags().StringVar(&routerUser, "user", "", "router username")
	check2PCCmd.Flags().StringVar(&routerDatabase, "database", "", "router database")
	check2PCCmd.Flags().StringVar(&routerPassword, "password", "", "router password")

	checkRefCmd.Flags().StringVar(&routerHost, "host", "", "router hostname")
	checkRefCmd.Flags().StringVar(&routerPort, "port", "6432", "router port")
	checkRefCmd.Flags().StringVar(&routerUser, "user", "", "router username")
	checkRefCmd.Flags().StringVar(&routerDatabase, "database", "", "router database")
	checkRefCmd.Flags().StringVar(&routerPassword, "password", "", "router password")
	checkRefCmd.Flags().BoolVar(&simpleProtocol, "simple-protocol", true, "use simple protocol in queries")
	checkRefCmd.Flags().StringVar(&coordinatorCfgPath, "coordinator-config", "", "path to coordinator config file")
	if err := checkRefCmd.MarkFlagRequired("coordinator-config"); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "error setting up check-ref command: %s", err)
	}

	recoverKeyRangesCmd.Flags().BoolVar(&dryRun, "dry-run", false, "only check key ranges, do not delete anything")
	recoverKeyRangesCmd.Flags().StringVar(&coordAddr, "coordinator-addr", "localhost:7003", "coordinator grpc api address")
	recoverKeyRangesCmd.Flags().StringVar(&coordinatorCfgPath, "coordinator-config", "", "path to coordinator config file")

	verifyKeyRangeCmd.Flags().StringVarP(&keyRangeId, "key-range", "k", "", "ID of the key range to check")

	checkMigrationsCmd.Flags().StringVar(&stateFilePath, "file", "", "result file path")
	checkMigrationsCmd.Flags().StringVar(&routerHost, "host", "", "router hostname")
	checkMigrationsCmd.Flags().StringVar(&routerPort, "port", "6432", "router port")
	checkMigrationsCmd.Flags().StringVar(&routerUser, "user", "", "router username")
	checkMigrationsCmd.Flags().StringVar(&routerDatabase, "database", "", "router database")
	checkMigrationsCmd.Flags().StringVar(&routerPassword, "password", "", "router password")

	rootCmd.PersistentFlags().StringVarP(&shardDataFilePath, "shard-data", "c", "/etc/spqr/shard-data.yaml", "path to shard data config")
	rootCmd.PersistentFlags().StringArrayVar(&qdbAddrs, "etcd-addr", []string{"localhost:2389"}, "etcd address to retrieve metadata")
	rootCmd.AddCommand(checkCmd)
	rootCmd.AddCommand(check2PCCmd)
	rootCmd.AddCommand(recoverKeyRangesCmd)
	rootCmd.AddCommand(verifyKeyRangeCmd)
	rootCmd.AddCommand(checkMigrationsCmd)
	rootCmd.AddCommand(checkRefCmd)
}

func main() {
	err := rootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

type keyRangeExt struct {
	*kr.KeyRange
	UpperBound kr.KeyRangeBound
}

func getQDBData(ctx context.Context, db *qdb.EtcdQDB, shardData map[string]*config.ShardConnect) (keyRangesMap map[string]map[string][]*keyRangeExt, distributionsMap map[string]*distributions.Distribution, err error) {
	keyRangesMap = make(map[string]map[string][]*keyRangeExt)
	distributionsMap = make(map[string]*distributions.Distribution)
	dss, err := db.ListDistributions(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("could not list distributions: %w", err)
	}
	for _, ds := range dss {
		distributionsMap[ds.ID] = distributions.DistributionFromDB(ds)
		for id := range shardData {
			if _, ok := keyRangesMap[id]; !ok {
				keyRangesMap[id] = map[string][]*keyRangeExt{}
			}
			keyRangesMap[id][ds.ID] = make([]*keyRangeExt, 0)
		}
		krs, err := db.ListKeyRanges(ctx, ds.ID)
		if err != nil {
			return nil, nil, fmt.Errorf("could not list key ranges: %w", err)
		}
		if len(krs) == 0 {
			for id := range shardData {
				delete(keyRangesMap[id], ds.ID)
			}
			continue
		}
		krsInternal := make([]*keyRangeExt, len(krs))
		for i, krDb := range krs {
			keyRange, err := kr.KeyRangeFromDB(krDb, ds.ColTypes)
			if err != nil {
				return nil, nil, err
			}
			krsInternal[i] = &keyRangeExt{
				KeyRange: keyRange,
			}
		}
		slices.SortFunc(krsInternal, func(l *keyRangeExt, r *keyRangeExt) int {
			if kr.CmpRangesLess(l.LowerBound, r.LowerBound, ds.ColTypes) {
				return -1
			}
			if kr.CmpRangesEqual(l.LowerBound, r.LowerBound, ds.ColTypes) {
				return 0
			}
			return 1
		})
		for i := range len(krsInternal) - 1 {
			krsInternal[i].UpperBound = krsInternal[i+1].LowerBound
		}
		for _, keyRange := range krsInternal {
			if _, ok := keyRangesMap[keyRange.ShardID]; !ok {
				keyRangesMap[keyRange.ShardID] = map[string][]*keyRangeExt{}
			}
			if _, ok := keyRangesMap[keyRange.ShardID][ds.ID]; !ok {
				keyRangesMap[keyRange.ShardID][ds.ID] = make([]*keyRangeExt, 0)
			}
			keyRangesMap[keyRange.ShardID][ds.ID] = append(keyRangesMap[keyRange.ShardID][ds.ID], keyRange)
		}
	}

	return keyRangesMap, distributionsMap, nil
}

func checkShard(ctx context.Context, shardId string, shardConn *config.ShardConnect, keyRangesMap map[string][]*keyRangeExt, distributionsMap map[string]*distributions.Distribution, tableSampleSize float64) ([]any, string, error) {
	var conn *pgx.Conn
	var err error
	if routerHost != "" {
		conn, err = connectRouter(ctx, "prefer-standby", shardConn)
	} else {
		conn, err = connectWithTSA(ctx, shardConn, "prefer-standby")
	}
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = conn.Close(ctx) }()
	if routerHost != "" {
		if _, err := conn.Exec(ctx, fmt.Sprintf("SET __spqr__execute_on TO \"%s\"", shardId)); err != nil {
			return nil, "", err
		}
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for dsId, krs := range keyRangesMap {
		ds, ok := distributionsMap[dsId]
		if !ok {
			return nil, "", fmt.Errorf("distribution \"%s\" not found in distributions map", dsId)
		}
		if len(ds.FQNRelations)+len(ds.Relations) == 0 {
			continue
		}
		rels := make([]*distributions.DistributedRelation, 0, len(ds.FQNRelations)+len(ds.Relations))
		for _, rel := range ds.Relations {
			rels = append(rels, rel)
		}
		for _, rel := range ds.FQNRelations {
			rels = append(rels, rel)
		}
		for _, rel := range rels {
			tableExists, err := datatransfers.CheckTableExists(ctx, tx, rel.Relation)
			if err != nil {
				return nil, "", fmt.Errorf("failed to check if relation \"%s\" exists: %w", rel.Relation.String(), err)
			}
			if !tableExists {
				continue
			}
			krQueries := make([]string, 0, len(krs))
			for _, keyRange := range krs {
				cond, err := kr.GetKRCondition(rel, keyRange.KeyRange, keyRange.UpperBound, "")
				if err != nil {
					return nil, "", err
				}
				krQueries = append(krQueries, "("+cond+")")
			}
			query := fmt.Sprintf("SELECT * FROM %s TABLESAMPLE SYSTEM(%f) WHERE NOT (%s) LIMIT 1", rel.Relation.String(), tableSampleSize, strings.Join(krQueries, " OR "))
			if len(krs) == 0 {
				query = fmt.Sprintf("SELECT * FROM %s TABLESAMPLE SYSTEM(%f) LIMIT 1", rel.Relation.String(), tableSampleSize)
			}
			rows, err := tx.Query(ctx, query)
			if err != nil {
				return nil, "", err
			}
			defer rows.Close()
			if rows.Next() {
				vals, err := rows.Values()
				if err != nil {
					return nil, "", err
				}
				return vals, rel.Relation.String(), nil
			}
		}
	}
	_ = tx.Commit(ctx)
	return nil, "", nil
}

func checkRefOnShard(ctx context.Context, shardId string, shardData map[string]*config.ShardConnect, rels []*rrelation.ReferenceRelation, baseShardId string) error {
	shardConn, ok := shardData[shardId]
	if !ok {
		return fmt.Errorf("shard \"%s\" not found in shard data", shardId)
	}
	var conn *pgx.Conn
	var err error
	if routerHost != "" {
		conn, err = connectRouter(ctx, config.TargetSessionAttrsRW, shardConn)
	} else {
		conn, err = connectWithTSA(ctx, shardConn, config.TargetSessionAttrsRW)
	}
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	if len(rels) == 0 {
		return nil
	}
	schemaMap := make(map[string]struct{})
	schemaMap[rels[0].RelationName.GetSchema()] = struct{}{}
	serverName, err := datatransfers.SetupFDW(ctx, nil, conn, baseShardId, shardId, schemaMap, shardData)
	if err != nil {
		return err
	}
	if routerHost != "" {
		if _, err := conn.Exec(ctx, fmt.Sprintf("SET __spqr__execute_on TO \"%s\"", shardId)); err != nil {
			return err
		}
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, rel := range rels {
		if !slices.Contains(rel.ShardIDs, shardId) {
			continue
		}
		if err := func() error {
			cols, err := getRefTableCols(ctx, tx, rel.RelationName)
			if err != nil {
				return err
			}
			foreignSchemaName := fmt.Sprintf("\"%s_%s\"", serverName, rel.RelationName.GetSchema())
			rows, err := tx.Query(ctx, fmt.Sprintf("SELECT (%s) FROM %s EXCEPT (SELECT (%s) FROM %s.\"%s\")", strings.Join(cols, ","), rel.RelationName.QuotedString(), strings.Join(cols, ","), foreignSchemaName, rel.RelationName.RelationName))
			if err != nil {
				return err
			}
			defer rows.Close()
			printAny := false
			for rows.Next() {
				if !printAny {
					fmt.Println("extra on", shardId, "compared with", baseShardId)
					fmt.Println("table", rel.RelationName.String())
					fmt.Println("columns", cols)
					printAny = true
				}
				vals, err := rows.Values()
				if err != nil {
					return err
				}
				fmt.Printf("%v\n", vals)
			}
			rows, err = tx.Query(ctx, fmt.Sprintf("SELECT (%s) FROM %s.\"%s\" EXCEPT (SELECT (%s) FROM %s)", strings.Join(cols, ","), foreignSchemaName, rel.RelationName.RelationName, strings.Join(cols, ","), rel.RelationName.QuotedString()))
			if err != nil {
				return err
			}
			if printAny {
				fmt.Println()
			}
			defer rows.Close()
			printAny = false
			for rows.Next() {
				if !printAny {
					fmt.Println("extra on", baseShardId, "compared with", shardId)
					fmt.Println("table", rel.RelationName.String())
					fmt.Println("columns", cols)
					printAny = true
				}
				vals, err := rows.Values()
				if err != nil {
					return err
				}
				fmt.Printf("%v\n", vals)
			}
			if printAny {
				fmt.Println()
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	return nil
}

func getRefTableCols(ctx context.Context, db datatransfers.Queryable, relationFQN *rfqn.RelationFQN) ([]string, error) {
	cols := make([]string, 0)
	// try to compare through primary key
	indRows, err := db.Query(ctx, `
	SELECT 
		a.attname AS column_name
	FROM pg_index i
	JOIN pg_attribute a 
		ON a.attrelid = i.indrelid 
		AND a.attnum = ANY(i.indkey)
	WHERE i.indrelid = $1::regclass
  		AND (i.indisprimary OR i.indisunique);
`,
		relationFQN.String())
	if err != nil {
		return nil, fmt.Errorf("failed to get columns of table \"%s\": %s", relationFQN.String(), err)
	}
	defer indRows.Close()
	if indRows.Next() {
		colName := ""
		if err := indRows.Scan(&colName); err != nil {
			return nil, fmt.Errorf("error scanning column name: %s", err)
		}
		cols = append(cols, colName)
		return cols, nil
	}
	// as a backup, select columns where type is not a timestamp
	colRows, err := db.Query(ctx, `
	SELECT
		column_name 
	FROM
		information_schema.columns
	WHERE table_schema = $1 AND table_name = $2 AND NOT (data_type LIKE 'timestamp %')`,
		relationFQN.GetSchema(), strings.ToLower(relationFQN.RelationName))
	if err != nil {
		return nil, fmt.Errorf("failed to get columns of table \"%s\": %s", relationFQN.String(), err)
	}
	for colRows.Next() {
		colName := ""
		if err := colRows.Scan(&colName); err != nil {
			return nil, fmt.Errorf("error scanning column name: %s", err)
		}
		cols = append(cols, colName)
	}
	if len(cols) == 0 {
		/* Is that expected? */
		return nil, fmt.Errorf("failed to fetch relation columns")
	}
	return cols, nil
}

func connectRouter(ctx context.Context, tsa string, shardConn *config.ShardConnect) (*pgx.Conn, error) {
	var connConfig *pgx.ConnConfig
	var err error
	if routerUser != "" {
		connConfig, err = pgx.ParseConfig(fmt.Sprintf("user=%s host=%s port=%s dbname=%s password=%s target_session_attrs=%s", routerUser, routerHost, routerPort, routerDatabase, routerPassword, tsa))
	} else {
		connConfig, err = pgx.ParseConfig(fmt.Sprintf("user=%s host=%s port=%s dbname=%s password=%s target_session_attrs=%s", shardConn.User, routerHost, routerPort, shardConn.DB, shardConn.Password, tsa))
	}
	if err != nil {
		return nil, err
	}
	if simpleProtocol {
		connConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	}
	return pgx.ConnectConfig(ctx, connConfig)
}

func connectWithTSA(ctx context.Context, shardConn *config.ShardConnect, tsa string) (*pgx.Conn, error) {
	connConfig, err := pgx.ParseConfig(config.AddTSA(shardConn.GetCombinedConnString(), tsa))
	if err != nil {
		return nil, err
	}
	return pgx.ConnectConfig(ctx, connConfig)
}

type stuckPreparedTx struct {
	shard    string
	gid      string
	prepared time.Time
	age      time.Duration
}

func findStuckPreparedTxs(ctx context.Context, shardData map[string]*config.ShardConnect, maxAge time.Duration) ([]stuckPreparedTx, error) {
	shardIDs := make([]string, 0, len(shardData))
	for id := range shardData {
		shardIDs = append(shardIDs, id)
	}
	sort.Strings(shardIDs)

	stuckTxs := make([]stuckPreparedTx, 0)
	for _, shardID := range shardIDs {
		shardConf := shardData[shardID]
		if err := func() error {
			var conn *pgx.Conn
			var err error
			if routerHost != "" {
				conn, err = connectRouter(ctx, config.TargetSessionAttrsRW, shardConf)
				if err != nil {
					return fmt.Errorf("could not connect to router: %w", err)
				}
			} else {
				conn, err = connectWithTSA(ctx, shardConf, config.TargetSessionAttrsRW)
				if err != nil {
					return fmt.Errorf("could not connect to shard %q: %w", shardID, err)
				}
			}
			defer func() { _ = conn.Close(ctx) }()

			if routerHost != "" {
				if _, err := conn.Exec(ctx, fmt.Sprintf("SET __spqr__execute_on TO \"%s\"", shardID)); err != nil {
					return fmt.Errorf("could not set shard to execute on in router: %w", err)
				}
			}
			rows, err := conn.Query(ctx, `
				SELECT gid, prepared, EXTRACT(EPOCH FROM (clock_timestamp() - prepared))
				FROM pg_prepared_xacts
				WHERE prepared < clock_timestamp() - $1::interval
				ORDER BY prepared`, maxAge)
			if err != nil {
				return fmt.Errorf("could not query prepared transactions on shard %q: %w", shardID, err)
			}
			defer rows.Close()

			for rows.Next() {
				var tx stuckPreparedTx
				var ageSeconds float64
				tx.shard = shardID
				if err := rows.Scan(&tx.gid, &tx.prepared, &ageSeconds); err != nil {
					return fmt.Errorf("could not read prepared transaction on shard %q: %w", shardID, err)
				}
				tx.age = time.Duration(ageSeconds * float64(time.Second))
				stuckTxs = append(stuckTxs, tx)
			}
			if err := rows.Err(); err != nil {
				return fmt.Errorf("could not read prepared transactions on shard %q: %w", shardID, err)
			}
			return nil
		}(); err != nil {
			return nil, err
		}
	}
	return stuckTxs, nil
}

func getFailedTaskGroups(ctx context.Context, db *qdb.EtcdQDB) (map[string]*qdb.MoveTaskGroup, error) {
	taskGroups, err := db.ListTaskGroups(ctx)
	if err != nil {
		return nil, err
	}
	for id := range taskGroups {
		status, err := db.GetTaskGroupStatus(ctx, id)
		if err != nil {
			return nil, err
		}
		if status == nil || status.State != string(tasks.TaskGroupError) {
			delete(taskGroups, id)
		}
	}
	return taskGroups, nil
}

func getTaskGroupsWithLockedKeyRanges(ctx context.Context, db *qdb.EtcdQDB, taskGroups map[string]*qdb.MoveTaskGroup) (map[string]*qdb.KeyRange, error) {
	res := make(map[string]*qdb.KeyRange)
	for id := range taskGroups {
		task, err := db.GetMoveTaskByGroup(ctx, id)
		if err != nil {
			return nil, err
		}
		if task == nil {
			delete(taskGroups, id)
			continue
		}
		keyRange, err := db.GetKeyRange(ctx, task.KrIdTemp)
		if err != nil {
			return nil, err
		}
		if keyRange.Locked {
			res[id] = keyRange
		}
	}
	return res, nil
}

func checkUnlockKeyRange(ctx context.Context, db *qdb.EtcdQDB, keyRange *kr.KeyRange, ds *distributions.Distribution, shardToConnCfg, shardFromConnCfg *config.ShardConnect) error {
	mngr := coord.NewCoordinator(db, nil, qdb.DefaultMaxTxnSize)
	nextBound, err := datatransfers.ResolveNextBound(ctx, keyRange, &mngr)
	if err != nil {
		return err
	}
	fromConn, err := connectWithTSA(ctx, shardFromConnCfg, "read-write")
	if err != nil {
		return err
	}
	fromCounts, err := getEntriesCountByRelation(ctx, keyRange, nextBound, fromConn, ds)
	if err != nil {
		return err
	}
	toConn, err := connectWithTSA(ctx, shardToConnCfg, "read-write")
	if err != nil {
		return err
	}
	toCounts, err := getEntriesCountByRelation(ctx, keyRange, nextBound, toConn, ds)
	if err != nil {
		return err
	}
	for rel, fromCount := range fromCounts {
		toCount, ok := toCounts[rel]
		if !ok {
			return fmt.Errorf("malformed map of relations to entries count")
		}
		if toCount != 0 && fromCount != toCount {
			return fmt.Errorf("cannot unlock key range: in relation \"%s\" %d entries on source shard, %d entries on destination shard", rel, fromCount, toCount)
		}
	}
	// key range safe to unlock (TODO: possibly delete from dest shard?)
	return nil
}

func getEntriesCountByRelation(ctx context.Context, keyRange *kr.KeyRange, nextBound kr.KeyRangeBound, conn *pgx.Conn, ds *distributions.Distribution) (map[string]int, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	relToCount := map[string]int{}
	for _, rel := range ds.ListRelations() {
		tableExists, err := datatransfers.CheckTableExists(ctx, tx, rel.Relation)
		if err != nil {
			return nil, err
		}
		relFullName := rel.QualifiedName().String()
		if !tableExists {
			relToCount[relFullName] = 0
			continue
		}
		krCondition, err := kr.GetKRCondition(rel, keyRange, nextBound, "")
		if err != nil {
			return nil, err
		}
		count, err := datatransfers.GetEntriesCount(ctx, tx, relFullName, krCondition)
		if err != nil {
			return nil, err
		}
		relToCount[relFullName] = count
	}
	_ = tx.Commit(ctx)
	return relToCount, nil
}

func processKeyRange(ctx context.Context, db *qdb.EtcdQDB, keyRangeService protos.KeyRangeServiceClient, taskGroupId string, keyRange *kr.KeyRange, shardData map[string]*config.ShardConnect, dsMap map[string]*distributions.Distribution, dryRun bool) error {
	// 1. Lock task group
	// 2. Check & unlock key range
	// 3. Delete/move task group & respective redistribute task
	// TODO: transactional unlock & delete
	taskGroup, err := db.GetMoveTaskGroup(ctx, taskGroupId)
	if err != nil {
		return err
	}
	fromConnCfg, ok := shardData[keyRange.ShardID]
	if !ok {
		return fmt.Errorf("source key range \"%s\" not found in shard_data config", taskGroup.KrIdFrom)
	}
	toConnCfg, ok := shardData[taskGroup.ShardToId]
	if !ok {
		return fmt.Errorf("destination key range \"%s\" not found in shard_data config", taskGroup.KrIdFrom)
	}
	ds, ok := dsMap[keyRange.Distribution]
	if !ok {
		return fmt.Errorf("distribution \"%s\" not found in map", keyRange.Distribution)
	}
	if err := checkUnlockKeyRange(ctx, db, keyRange, ds, toConnCfg, fromConnCfg); err != nil {
		log.Printf("key range not safe to unlock: %s", err)
		return nil
	}
	if dryRun {
		log.Printf("key range to unlock: \"%s\"", keyRange.ID)
		return nil
	}
	if err := db.TryTaskGroupLock(ctx, taskGroupId, "spqr-monitor recover"); err != nil {
		log.Printf("failed to lock task group \"%s\", skipping...\n", taskGroupId)
		return nil
	}
	if _, err := keyRangeService.UnlockKeyRange(ctx, &protos.UnlockKeyRangeRequest{Id: []string{keyRange.ID}}); err != nil {
		return err
	}
	var moveOp *qdb.MoveKeyRange
	// TODO: lock key range for moves somehow?? Or check for auto-recovery to be disabled
	ls, err := db.ListKeyRangeMoves(ctx)
	if err != nil {
		return err
	}

	for _, krm := range ls {
		if krm.KeyRangeID == keyRange.ID {
			moveOp = krm
		}
	}
	if moveOp != nil {
		if err := db.DeleteKeyRangeMove(ctx, moveOp.MoveId, true); err != nil {
			return err
		}
	}

	tx, err := db.GetTransferTx(ctx, keyRange.ID)
	if err != nil {
		spqrlog.Zero.Error().Err(err).Msg("error getting data transfer transaction from qdb")
	}
	if tx != nil {
		if err := db.RemoveTransferTx(ctx, keyRange.ID); err != nil {
			return err
		}
	}
	status, err := db.GetTaskGroupStatus(ctx, taskGroupId)
	if err != nil {
		return err
	}

	log.Printf("deleting task group \"%s\". source key range: \"%s\", dest key range: \"%s\", state: \"%s\", error msg: \"%s\"", taskGroupId, taskGroup.KrIdFrom, taskGroup.KrIdTo, status.State, status.Message)
	return db.DropMoveTaskGroup(ctx, taskGroupId)
}

func canonicalColumns(cols map[string]struct{}) string {
	names := make([]string, 0, len(cols))
	for col := range cols {
		names = append(names, col)
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

func pickMajority(setCounts map[string]int) string {
	best := ""
	bestCount := -1
	for set, count := range setCounts {
		if count > bestCount || (count == bestCount && set < best) {
			best = set
			bestCount = count
		}
	}
	return best
}
