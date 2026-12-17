# clickhouse-proto-gen

A standalone CLI tool that connects to a ClickHouse cluster, introspects one or more tables, and generates corresponding Protocol Buffer (.proto) schema files.

## Features

- 🔍 **Auto-discovery**: Connects to ClickHouse and automatically extracts table schemas
- 📋 **Type mapping**: Intelligently maps ClickHouse types to appropriate Proto3 types
- 📝 **Comments preservation**: Optionally includes table and column comments in generated proto files
- 🎯 **Selective generation**: Generate proto for specific tables or all tables in a database
- ⚙️ **Configurable**: Supports both CLI flags and YAML configuration files
- 📦 **Organized Output**: Generates separate proto files for each table for better organization
- 🧱 **Scannable row structs**: Generates `<table>.row.go` with plain Go structs (`ch:` tags) that scan directly from the built queries via clickhouse-go's `ScanStruct`, plus `ToProto()` converters

### Generated Go helpers

For every table with a sorting key the tool emits, next to the `.proto` file:

- `<table>.go` — `BuildList<Table>Query` / `BuildGet<Table>Query` SQL builders returning a parameterized `SQLQuery`
- `<table>.row.go` — `<Table>Row`, a ClickHouse-scannable struct whose field types match the SELECT expressions of the built queries (DateTime → unix seconds, DateTime64 → legacy unix microseconds plus exact `_unix_nano` companions for scalar precision 7–9, Date/decimals/large ints → strings, Nullable → pointers). Scan with `rows.ScanStruct(&row)` and convert with `row.ToProto()`.

Consumers get a compile-time-safe path from ClickHouse to typed Go with no hand-written SQL:

```go
q, _ := clickhouse.BuildListDimNodeQuery(req)
rows, _ := conn.Query(ctx, q.Query, q.Args...)
for rows.Next() {
    var row clickhouse.DimNodeRow
    _ = rows.ScanStruct(&row)
    node := row.ToProto()
}
```

## Installation

### Using Docker

```bash
docker pull ethpandaops/clickhouse-proto-gen:latest
```

### Using Go

```bash
go install github.com/ethpandaops/clickhouse-proto-gen/cmd/clickhouse-proto-gen@latest
```

Or build from source:

```bash
git clone https://github.com/ethpandaops/clickhouse-proto-gen
cd clickhouse-proto-gen
go build -o clickhouse-proto-gen ./cmd/clickhouse-proto-gen
```

## Quick Start

### Using Docker

Mount the current directory as a volume to generate proto files directly into your project:

```bash
# Basic usage - generate proto files in ./proto directory
docker run --rm -v "$(pwd):/workspace" \
  ethpandaops/clickhouse-proto-gen \
  --dsn "clickhouse://user:pass@host.docker.internal:9000/mydb" \
  --tables users,orders \
  --out /workspace/proto \
  --package myapp.v1 \
  --go-package github.com/myorg/myapp/gen/v1

# Generate for multiple tables with comments
docker run --rm -v "$(pwd):/workspace" \
  ethpandaops/clickhouse-proto-gen \
  --dsn "clickhouse://user:pass@host.docker.internal:9000/mydb" \
  --tables users,products,orders,inventory \
  --out /workspace/proto \
  --package ecommerce.v1 \
  --go-package github.com/mycompany/ecommerce/pb/v1 \
  --include-comments

# Connect to ClickHouse on custom network
docker run --rm -v "$(pwd):/workspace" --network=my_network \
  ethpandaops/clickhouse-proto-gen \
  --dsn "clickhouse://user:pass@clickhouse:9000/production" \
  --tables events,metrics \
  --out /workspace/generated/proto \
  --verbose
```

**Note for Docker users:**
- Use `host.docker.internal` instead of `localhost` to connect to ClickHouse running on your host machine
- Mount your desired output directory to `/workspace` or another path inside the container
- All output paths should be relative to the mounted volume path
- Add `--network` flag if ClickHouse is running in a Docker network

### Basic usage with CLI flags

```bash
# Generate proto for specific tables
clickhouse-proto-gen \
  --dsn "clickhouse://user:pass@localhost:9000/mydb" \
  --tables users,orders \
  --out ./proto \
  --package myapp.v1 \
  --go-package github.com/myorg/myapp/gen/v1

# Generate proto for specific database tables
clickhouse-proto-gen \
  --dsn "clickhouse://user:pass@localhost:9000/mydb" \
  --tables table1,table2,table3 \
  --out ./proto
```

### Using a configuration file

```bash
clickhouse-proto-gen --config config.yaml
```

## Configuration

### YAML Configuration File

Create a `config.yaml` file:

```yaml
# ClickHouse connection string
dsn: clickhouse://user:password@localhost:9000/mydb

# Tables to generate proto for (required)
tables:
  - users
  - orders
  - products

# Output directory for generated files
output_dir: ./proto

# Proto package name
package: myapp.clickhouse.v1

# Go package import path
go_package: github.com/myorg/myapp/gen/clickhousev1

# Include ClickHouse comments in proto files
include_comments: true

# Maximum page size for List operations (default: 10000)
max_page_size: 10000
```

See [config.example.yaml](config.example.yaml) for a complete example with all available options.

### CLI Flags

| Flag | Description | Default |
|------|-------------|---------|
| `--dsn` | ClickHouse DSN | Required |
| `--tables` | Comma-separated list of tables | Required (unless `--all-tables`) |
| `--all-tables` | Generate for all non-system tables in the database (ignores `--tables`) | false |
| `--out` | Output directory | `./proto` |
| `--package` | Proto package name | `clickhouse.v1` |
| `--go-package` | Go package import path | - |
| `--include-comments` | Include comments in proto | true |
| `--max-page-size` | Maximum page size for List operations | 10000 |
| `--bigint-to-string` | Convert Int64/UInt64 fields to string (see below) | - |
| `--enable-api` | Emit `google.api.http` annotations for REST endpoints | false |
| `--api-base-path` | Base path for API endpoints (requires `--enable-api`) | `/api/v1` |
| `--api-table-prefixes` | Only expose tables matching these prefixes via REST (e.g. `fct_,dim_`) | - |
| `--config` | Path to YAML config file | - |
| `--verbose` | Enable verbose output | false |
| `--debug` | Enable debug output | false |

## Type Mapping

### Default Mappings

| ClickHouse Type | Proto Type | Notes |
|-----------------|------------|-------|
| `Int8`, `Int16`, `Int32` | `int32` | |
| `Int64` | `int64` | Can be converted to `string` (see BigInt Conversion below) |
| `Int128`, `Int256`, `UInt128`, `UInt256` | `string` | No native support in protobuf |
| `UInt8`, `UInt16`, `UInt32` | `uint32` | |
| `UInt64` | `uint64` | Can be converted to `string` (see BigInt Conversion below) |
| `Float32` | `float` | |
| `Float64` | `double` | |
| `Decimal*` | `string` | Preserves precision |
| `String`, `FixedString` | `string` | |
| `Date`, `Date32` | `string` | `YYYY-MM-DD` format |
| `DateTime` | `uint32` | Unix timestamp (seconds) |
| `DateTime64` | `int64` | Unix timestamp (microseconds) |
| `Bool` | `bool` | |
| `UUID` | `string` | |
| `Array(T)` | `repeated T` | |
| `Nullable(T)` | Google wrapper type | e.g. `Nullable(String)` -> `google.protobuf.StringValue` |
| `LowCardinality(T)` | `T` | Unwraps to base type |
| `Map(K, V)` | `map<K, V>` | Native proto map; falls back to `string` for unsupported key types |
| `Tuple` | `string` | JSON representation |
| `Enum8`, `Enum16` | `string` | Enum value as string |
| `IPv4`, `IPv6` | `string` | IP address as string |
| `JSON` | `string` | JSON representation |

### BigInt to String Conversion

**Problem**: JavaScript's `Number` type cannot safely represent integers beyond `Number.MAX_SAFE_INTEGER` (2^53-1 = 9,007,199,254,740,991). Large Int64/UInt64 values lose precision when parsed from JSON.

This project provides a way to convert specific (or all) Int64/UInt64 fields to string to preserve precision for JavaScript/TypeScript clients.

#### Configuration Methods

**1. YAML Configuration**

```yaml
conversion:
  bigint_to_string:
    fct_my_table:
      - my_column_a
      - my_column_b
    int_my_other_table:
      - my_column_x
      - my_column_z
```

**2. CLI Flags (Quick testing or scripting)**

```bash
# Exact field in exact table
--bigint-to-string "fct_my_table.my_column_a"

# Specific field in all tables
--bigint-to-string "*.my_column_x"

# All fields in specific table
--bigint-to-string "int_my_other_table.*"

# ALL Int64/UInt64 fields in ALL tables
--bigint-to-string "*.*"

# Multiple patterns (comma-separated)
--bigint-to-string "*.my_column_b,*.my_column_y,fct_my_table.*"
```

## Examples

### Example 1: Generate proto for specific tables

```bash
clickhouse-proto-gen \
  --dsn "clickhouse://localhost:9000/default" \
  --tables "users,products,orders" \
  --out ./proto \
  --package ecommerce.v1
```

This generates:
- `./proto/users.proto`
- `./proto/products.proto`
- `./proto/orders.proto`

### Example 2: Cross-database generation

```bash
clickhouse-proto-gen \
  --dsn "clickhouse://localhost:9000" \
  --tables "db1.users,db2.products,db3.orders" \
  --out ./proto
```

### Example 3: Generate for every table in a database

Omit `--tables` and pass `--all-tables` to discover and generate proto for all
non-system tables (everything outside `system`, `information_schema`, and
`INFORMATION_SCHEMA`):

```bash
clickhouse-proto-gen \
  --dsn "clickhouse://localhost:9000/mydb" \
  --all-tables \
  --out ./proto
```

### Example Output

For a ClickHouse table:

```sql
CREATE TABLE users (
    id UInt64,
    email String,
    name Nullable(String),
    created_at DateTime,
    tags Array(String)
) ENGINE = MergeTree()
ORDER BY id
COMMENT = 'User accounts table';
```

Generates proto:

```protobuf
syntax = "proto3";

package myapp.v1;

import "common.proto";
import "google/protobuf/wrappers.proto";

option go_package = "github.com/myorg/myapp/gen/v1";

// User accounts table
message Users {
  uint64 id = 11;
  string email = 12;
  google.protobuf.StringValue name = 13;  // Nullable(String) -> wrapper type
  uint32 created_at = 14;                  // DateTime -> Unix seconds
  repeated string tags = 15;
}
```

> Field numbers are derived from each column's ordinal position plus an offset of 10
> (so the first column is `11`), leaving `1-10` reserved.
>
> Because this table has an `ORDER BY` key, a `UsersService` with `List` and `Get`
> RPCs (and their request/response messages, with per-column filters) is also
> generated — omitted here for brevity.

## Development

### Building

```bash
make build
```

### Running tests

```bash
make test
```

### Linting

```bash
make lint
```

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## License

MIT License - see [LICENSE](LICENSE) file for details

## Support

For issues and feature requests, please use the [GitHub issue tracker](https://github.com/ethpandaops/clickhouse-proto-gen/issues).


### Preserving query fidelity

Existing protobuf field numbers, scalar/repeated types, and timestamp units stay
unchanged. Regenerate the protobuf messages **and** SQL/row helpers together.

- `Array(Nullable(T))` also emits `<column>_nulls`: a repeated bool with one entry
  per original array position. `true` means NULL; the legacy values array keeps
  its default placeholder. For example `[NULL, 0, 7]` becomes values `[0, 0, 7]`
  and nulls `[true, false, false]`. Consumers must check that the lengths match.
  A nonempty values array with no bitmap from an old producer has **unknown**
  nullability. An empty array needs no bitmap entries. Array filters apply to
  the original nullable column, so searching for zero does not match NULL.
- Scalar `DateTime64(7..9)` also emits `<column>_unix_nano`, in signed Unix
  nanoseconds, with presence (optional int64 or the nullable wrapper). The old
  field remains microseconds. `DateTime` and `DateTime64(0..6)` are unchanged.
  Arrays of DateTime64 retain their existing microsecond representation.
- List requests accept a matching `_unix_nano` filter, including equality,
  inclusive ranges, comparisons, IN/NOT IN and nullable checks. Get requests
  accept an optional exact nanosecond key. Use either the old microsecond filter
  or the nanosecond alternative for a column, never both. Sorting uses the
  original high-precision timestamp, not the truncated SELECT alias.
- Companion field numbers are `100000 + column position` for NULL bitmaps and
  `200000 + column position` for nanosecond fields/filters. List request
  `page_size`, `page_token` and `order_by` are fixed at `300001`-`300003`, so
  appending a column never renumbers existing fields. Generation rejects reserved
  companion name/range collisions. Existing column ordinals must stay stable.

Old protobuf clients can ignore these additive fields and retain their previous
lossy view. New clients must use the companion fields for fidelity; this does not
change raw ClickHouse storage or migrate any database tables. The bitmap adds
one packed boolean per nullable array element; nanosecond values are emitted
alongside legacy timestamps during this compatible migration.

The generated SQL/driver/protobuf integration tests use isolated databases
named `query_fidelity_test` and `alias_columns_test` and drop them on
completion. Point them only at a local test server. CI runs them against a
ClickHouse 26.3 service:

```bash
docker run -d --rm --name query-fidelity-test -p 127.0.0.1:19090:9000 \
  -e CLICKHOUSE_SKIP_USER_SETUP=1 clickhouse/clickhouse-server:26.3-alpine
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
# Install protoc as well, and put protoc-gen-go on PATH.
CLICKHOUSE_TEST_DSN=clickhouse://127.0.0.1:19090/default \
  go test ./internal/protogen -run ClickHouseRoundTrip -v
docker stop query-fidelity-test
```

The tests compile newly generated helpers, scans real query results, round-trips
binary protobuf and JSON, checks NULL/zero/nonzero and empty arrays, and tests
nanosecond filter boundaries plus legacy lower-precision behavior. It also
selects, filters and sorts ALIAS, MATERIALIZED and EPHEMERAL columns on a table
that reads two shards, as a Distributed table does.
