package protogen

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	driver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ethpandaops/clickhouse-proto-gen/internal/clickhouse"
	"github.com/ethpandaops/clickhouse-proto-gen/internal/config"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestFidelityCompanionsAreAdditive(t *testing.T) {
	table := rowTestTable()
	table.Columns = append(table.Columns, clickhouse.Column{Name: "instant", Type: "DateTime64(9, 'UTC')", BaseType: "DateTime64", Position: 15})
	g := newRowTestGenerator(t)
	require.NoError(t, g.Generate([]*clickhouse.Table{table}))
	proto, err := os.ReadFile(filepath.Join(g.config.OutputDir, "events.proto"))
	require.NoError(t, err)
	require.Contains(t, string(proto), "repeated uint64 counts = 21;")
	require.Contains(t, string(proto), "repeated bool counts_nulls = 100011;")
	require.Contains(t, string(proto), "int64 instant = 25;")
	require.Contains(t, string(proto), "optional int64 instant_unix_nano = 200015;")
	require.Contains(t, string(proto), "Int64Filter instant_unix_nano = 200015;")
	for _, typ := range []string{"DateTime64(0)", "DateTime64(3)", "DateTime64(6)"} {
		col := clickhouse.Column{Name: "time", Type: typ, BaseType: "DateTime64"}
		require.False(t, hasNanoCompanion(&col))
		require.Empty(t, fidelitySelectExpressions(&col, table))
	}
	table.Columns = append(table.Columns, clickhouse.Column{Name: "counts_nulls", Type: "String", Position: 16})
	require.ErrorContains(t, g.Generate([]*clickhouse.Table{table}), "collides")
}

// This test exercises generated SQL -> native driver ScanStruct -> ToProto ->
// wire roundtrip, not merely template text. See README for the local container.
func TestFidelityClickHouseRoundTrip(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_TEST_DSN for generated query integration test")
	}
	opts, err := driver.ParseDSN(dsn)
	require.NoError(t, err)
	conn, err := driver.Open(opts)
	require.NoError(t, err)
	defer conn.Close()
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "CREATE DATABASE query_fidelity_test"))
	defer conn.Exec(ctx, "DROP DATABASE query_fidelity_test")
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE query_fidelity_test.samples (
 instant DateTime64(9, 'UTC'), maybe Nullable(DateTime64(9, 'UTC')),
 millis DateTime64(3, 'UTC'), micros DateTime64(6, 'UTC'),
 counts Array(Nullable(UInt64)), ordinary Array(UInt64), wei UInt256
 ) ENGINE=MergeTree ORDER BY instant`))
	require.NoError(t, conn.Exec(ctx, `INSERT INTO query_fidelity_test.samples VALUES
 ('2026-12-01 00:00:00.123456789', NULL, '2026-12-01 00:00:00.123', '2026-12-01 00:00:00.123456', [NULL,0,7], [0,7], 9000000000000000000),
 ('2026-12-01 00:00:00.123456790', '2026-12-01 00:00:00.123456791', '2026-12-01 00:00:00.123', '2026-12-01 00:00:00.123456', [NULL], [], 500000000000000000000000),
 ('2026-12-01 00:00:00.123457000', NULL, '2026-12-01 00:00:00.123', '2026-12-01 00:00:00.123457', [], [], 10000000000000000000)`))
	runGeneratedTest(t, loadTable(t, dsn, "query_fidelity_test", "samples"), "testdata/fidelity_integration_test.go.txt")
}

// This test runs the generated queries against a table that reads two shards,
// as a Distributed table does, which is where ALIAS columns used to fail.
func TestAliasColumnsClickHouseRoundTrip(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_TEST_DSN for generated query integration test")
	}
	opts, err := driver.ParseDSN(dsn)
	require.NoError(t, err)
	conn, err := driver.Open(opts)
	require.NoError(t, err)
	defer conn.Close()
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "CREATE DATABASE alias_columns_test"))
	defer conn.Exec(ctx, "DROP DATABASE alias_columns_test")
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE alias_columns_test.entities_local (
 updated DateTime, slot UInt32, seen DateTime, owner Nullable(String),
 entity Nullable(String) ALIAS owner, seen_hour DateTime ALIAS toStartOfHour(seen),
 seen_ns DateTime64(9, 'UTC') ALIAS toDateTime64(seen, 9, 'UTC') + toIntervalNanosecond(slot),
 seen_day Date ALIAS toDate(seen), doubled Array(UInt32) ALIAS arrayMap(slot -> (slot * 2), [slot]),
 slot_text String ALIAS concat(toString(slot) AS updated, updated),
 label String ALIAS concat(ifNull(entity, ''), '\'s'),
 slot_x2 UInt64 MATERIALIZED slot * 2, raw String EPHEMERAL ''
 ) ENGINE=ReplacingMergeTree(updated) ORDER BY slot`))
	require.NoError(t, conn.Exec(ctx, "CREATE TABLE alias_columns_test.entities AS remote('127.0.0.{1,2}', alias_columns_test, entities_local)"))
	require.NoError(t, conn.Exec(ctx, `INSERT INTO alias_columns_test.entities_local (updated, slot, seen, owner, raw) VALUES
 ('2026-12-17 13:00:00', 1, '2026-12-17 13:45:10', 'lido', 'x'),
 ('2026-12-17 13:00:00', 2, '2026-12-17 14:10:00', 'coinbase', 'y')`))
	table := loadTable(t, dsn, "alias_columns_test", "entities")
	// A remote() table reports no sorting key; a Distributed table takes its key from the local table.
	table.SortingKey = []string{"slot"}
	runGeneratedTest(t, table, "testdata/alias_integration_test.go.txt")
}

// This test runs the generated queries of a table whose sorting key holds expressions.
func TestSortingKeyExpressionsClickHouseRoundTrip(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_TEST_DSN for generated query integration test")
	}
	opts, err := driver.ParseDSN(dsn)
	require.NoError(t, err)
	conn, err := driver.Open(opts)
	require.NoError(t, err)
	defer conn.Close()
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "CREATE DATABASE sorting_key_test"))
	defer conn.Exec(ctx, "DROP DATABASE sorting_key_test")
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE sorting_key_test.ranks (
 updated DateTime, rank UInt32, policy Nullable(String), seen DateTime, name String
 ) ENGINE=ReplacingMergeTree(updated) ORDER BY (rank, ifNull(policy, '"z"'), toStartOfHour(seen), name)`))
	require.NoError(t, conn.Exec(ctx, `INSERT INTO sorting_key_test.ranks VALUES
 ('2026-12-17 13:00:00', 1, NULL, '2026-12-17 13:00:00', 'd'),
 ('2026-12-17 13:00:00', 1, 'x', '2026-12-17 14:00:00', 'c'),
 ('2026-12-17 13:00:00', 1, 'x', '2026-12-17 13:10:00', 'b'),
 ('2026-12-17 13:00:00', 1, 'x', '2026-12-17 13:50:00', 'a')`))
	runGeneratedTest(t, loadTable(t, dsn, "sorting_key_test", "ranks"), "testdata/sorting_key_integration_test.go.txt")
}

func loadTable(t *testing.T, dsn, database, tableName string) *clickhouse.Table {
	t.Helper()
	ctx := context.Background()
	service := clickhouse.NewService(dsn, logrus.New())
	require.NoError(t, service.Connect(ctx))
	defer service.Close()
	tables, err := service.GetTables(ctx, []clickhouse.TableName{{Database: database, Table: tableName}})
	require.NoError(t, err)
	return tables[0]
}

// runGeneratedTest generates code for table, then compiles and runs testFile
// against it in a module of its own.
func runGeneratedTest(t *testing.T, table *clickhouse.Table, testFile string) {
	t.Helper()
	_, err := exec.LookPath("protoc")
	require.NoError(t, err)
	_, err = exec.LookPath("protoc-gen-go")
	require.NoError(t, err)
	dir := t.TempDir()
	g := NewGenerator(&config.Config{OutputDir: dir, Package: "fidelity", GoPackage: "example.com/fidelity", MaxPageSize: 10000}, logrus.New())
	require.NoError(t, g.Generate([]*clickhouse.Table{table}))
	run := func(name string, args ...string) {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		out, commandErr := cmd.CombinedOutput()
		require.NoError(t, commandErr, "%s: %s", name, out)
	}
	run("protoc", "-I", dir, "--go_out=paths=source_relative:"+dir, "common.proto", table.Name+".proto")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fidelity\n\ngo 1.26.10\n\nrequire (\n github.com/ClickHouse/clickhouse-go/v2 v2.40.1\n google.golang.org/protobuf v1.36.11\n)\n"), 0o600))
	code, err := os.ReadFile(testFile)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fidelity_test.go"), code, 0o600))
	run("go", "test", "-mod=mod", "-v", ".")
}
