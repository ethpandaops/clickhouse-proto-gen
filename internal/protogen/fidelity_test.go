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
		require.Empty(t, fidelitySelectExpressions(&col))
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
	_, err := exec.LookPath("protoc")
	require.NoError(t, err)
	_, err = exec.LookPath("protoc-gen-go")
	require.NoError(t, err)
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
	service := clickhouse.NewService(dsn, logrus.New())
	require.NoError(t, service.Connect(ctx))
	defer service.Close()
	table, err := service.GetTable(ctx, "query_fidelity_test", "samples")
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
	run("protoc", "-I", dir, "--go_out=paths=source_relative:"+dir, "common.proto", "samples.proto")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fidelity\n\ngo 1.26.10\n\nrequire (\n github.com/ClickHouse/clickhouse-go/v2 v2.40.1\n google.golang.org/protobuf v1.36.11\n)\n"), 0o600))
	code, err := os.ReadFile("testdata/fidelity_integration_test.go.txt")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fidelity_test.go"), code, 0o600))
	run("go", "test", "-mod=mod", "-v", ".")
}
