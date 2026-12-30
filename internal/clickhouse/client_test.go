package clickhouse

import (
	"context"
	"os"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtractBaseType(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Simple type",
			input:    "Int32",
			expected: "Int32",
		},
		{
			name:     "Nullable type",
			input:    "Nullable(String)",
			expected: "String",
		},
		{
			name:     "Array type",
			input:    "Array(Int32)",
			expected: "Int32",
		},
		{
			name:     "Nested nullable array",
			input:    "Nullable(Array(String))",
			expected: "String",
		},
		{
			name:     "Type with parameters",
			input:    "FixedString(10)",
			expected: "FixedString",
		},
		{
			name:     "Decimal with parameters",
			input:    "Decimal(18, 2)",
			expected: "Decimal",
		},
		{
			name:     "DateTime64 with precision",
			input:    "DateTime64(3)",
			expected: "DateTime64",
		},
		{
			name:     "LowCardinality wrapper",
			input:    "LowCardinality(String)",
			expected: "String",
		},
		{
			name:     "Array of Nullable UInt64",
			input:    "Array(Nullable(UInt64))",
			expected: "UInt64",
		},
		{
			name:     "Array of Nullable String",
			input:    "Array(Nullable(String))",
			expected: "String",
		},
		{
			name:     "Nullable Array (different order)",
			input:    "Nullable(Array(Int32))",
			expected: "Int32",
		},
		{
			name:     "LowCardinality Nullable String",
			input:    "LowCardinality(Nullable(String))",
			expected: "String",
		},
		{
			name:     "Array of LowCardinality String",
			input:    "Array(LowCardinality(String))",
			expected: "String",
		},
		{
			name:     "Array of Nullable Decimal128",
			input:    "Array(Nullable(Decimal128(18)))",
			expected: "Decimal128",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := extractBaseType(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestParseSortingKey(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "Empty sorting key",
			input:    "",
			expected: nil,
		},
		{
			name:     "Single column",
			input:    "id",
			expected: []string{"id"},
		},
		{
			name:     "Multiple columns",
			input:    "user_id, created_at",
			expected: []string{"user_id", "created_at"},
		},
		{
			name:     "Columns with ASC/DESC",
			input:    "id ASC, created_at DESC, name",
			expected: []string{"id", "created_at", "name"},
		},
		{
			name:     "Columns with parentheses",
			input:    "(id), (created_at)",
			expected: []string{"id", "created_at"},
		},
		{
			name:     "Complex sorting key",
			input:    "user_id ASC, (timestamp) DESC, status",
			expected: []string{"user_id", "timestamp", "status"},
		},
		{
			name:     "Extra spaces",
			input:    "  id  ,   created_at   ,  name  ",
			expected: []string{"id", "created_at", "name"},
		},
		{
			name:     "Function expression with ifNull",
			input:    "rank, ifNull(expiry_policy, '')",
			expected: []string{"rank", "ifNull(expiry_policy, '')"},
		},
		{
			name:     "Function expression with coalesce",
			input:    "id, coalesce(name, 'unknown')",
			expected: []string{"id", "coalesce(name, 'unknown')"},
		},
		{
			name:     "Multiple function expressions",
			input:    "rank, ifNull(policy, ''), coalesce(status, 'active')",
			expected: []string{"rank", "ifNull(policy, '')", "coalesce(status, 'active')"},
		},
		{
			name:     "Nested function expressions",
			input:    "id, ifNull(coalesce(a, b), '')",
			expected: []string{"id", "ifNull(coalesce(a, b), '')"},
		},
		{
			name:     "Function with multiple args",
			input:    "cityHash64(user_id, timestamp), created_at",
			expected: []string{"cityHash64(user_id, timestamp)", "created_at"},
		},
		{
			name:     "Mixed columns and functions with ASC/DESC",
			input:    "rank ASC, ifNull(expiry_policy, '') DESC",
			expected: []string{"rank", "ifNull(expiry_policy, '')"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := parseSortingKey(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSplitSortingKeyParts(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "Simple columns",
			input:    "a, b, c",
			expected: []string{"a", " b", " c"},
		},
		{
			name:     "Function with comma",
			input:    "rank, ifNull(policy, '')",
			expected: []string{"rank", " ifNull(policy, '')"},
		},
		{
			name:     "Nested functions",
			input:    "a, f(g(x, y), z)",
			expected: []string{"a", " f(g(x, y), z)"},
		},
		{
			name:     "Multiple nested parens",
			input:    "mod(cityHash64(concat(a, b)), 10), x",
			expected: []string{"mod(cityHash64(concat(a, b)), 10)", " x"},
		},
		{
			name:     "Empty input",
			input:    "",
			expected: []string{},
		},
		{
			name:     "Single column",
			input:    "id",
			expected: []string{"id"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := splitSortingKeyParts(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSplitDistributedArgs(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:  "Basic distributed args",
			input: "cluster_name, database, table",
			expected: []string{
				"cluster_name",
				" database",
				" table",
			},
		},
		{
			name:  "With sharding key",
			input: "cluster, db, tbl, rand()",
			expected: []string{
				"cluster",
				" db",
				" tbl",
				" rand()",
			},
		},
		{
			name:  "With quoted strings",
			input: "'cluster', 'database', 'table'",
			expected: []string{
				"'cluster'",
				" 'database'",
				" 'table'",
			},
		},
		{
			name:  "With complex expression",
			input: "cluster, db, table, cityHash64(user_id, timestamp)",
			expected: []string{
				"cluster",
				" db",
				" table",
				" cityHash64(user_id, timestamp)",
			},
		},
		{
			name:  "Nested parentheses",
			input: "cluster, db, table, mod(cityHash64(concat(user_id, '_', timestamp)), 10)",
			expected: []string{
				"cluster",
				" db",
				" table",
				" mod(cityHash64(concat(user_id, '_', timestamp)), 10)",
			},
		},
		{
			name:  "Double quoted strings",
			input: `"cluster", "database", "table"`,
			expected: []string{
				`"cluster"`,
				` "database"`,
				` "table"`,
			},
		},
		{
			name:  "Mixed quotes",
			input: `'cluster', "database", table`,
			expected: []string{
				`'cluster'`,
				` "database"`,
				` table`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := splitDistributedArgs(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestExtractUnderlyingTable(t *testing.T) {
	log := logrus.New()
	log.SetLevel(logrus.WarnLevel)
	s := &service{log: log}

	tests := []struct {
		name     string
		input    string
		expected *TableName
	}{
		{
			name:     "Not distributed table",
			input:    "MergeTree()",
			expected: nil,
		},
		{
			name:  "Basic distributed table",
			input: "Distributed(cluster, database, table)",
			expected: &TableName{
				Database: "database",
				Table:    "table",
			},
		},
		{
			name:  "Distributed with sharding key",
			input: "Distributed(cluster, database, table, rand())",
			expected: &TableName{
				Database: "database",
				Table:    "table",
			},
		},
		{
			name:  "Distributed with quoted names",
			input: "Distributed('cluster', 'database', 'table')",
			expected: &TableName{
				Database: "database",
				Table:    "table",
			},
		},
		{
			name:  "Distributed with double quotes",
			input: `Distributed("cluster", "database", "table")`,
			expected: &TableName{
				Database: "database",
				Table:    "table",
			},
		},
		{
			name:  "Complex sharding expression",
			input: "Distributed(cluster, db, tbl, cityHash64(user_id, timestamp))",
			expected: &TableName{
				Database: "db",
				Table:    "tbl",
			},
		},
		{
			name:     "Invalid distributed format",
			input:    "Distributed(cluster)",
			expected: nil,
		},
		{
			name:  "Extra spaces",
			input: "Distributed( cluster ,  database  ,  table  )",
			expected: &TableName{
				Database: "database",
				Table:    "table",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := s.extractUnderlyingTable(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestExtractDatabaseFromDSN is removed as the function is in main.go, not in this package
// The function could be moved to a utility package if needed for testing

func TestTable_Structure(t *testing.T) {
	table := &Table{
		Name:     "users",
		Database: "test",
		Comment:  "User accounts table",
		Columns: []Column{
			{
				Name:         "id",
				Type:         "UInt64",
				BaseType:     "UInt64",
				Position:     1,
				Comment:      "User ID",
				IsNullable:   false,
				IsArray:      false,
				DefaultKind:  "",
				DefaultValue: "",
			},
			{
				Name:         "name",
				Type:         "Nullable(String)",
				BaseType:     "String",
				Position:     2,
				Comment:      "User name",
				IsNullable:   true,
				IsArray:      false,
				DefaultKind:  "DEFAULT",
				DefaultValue: "'Anonymous'",
			},
			{
				Name:         "tags",
				Type:         "Array(String)",
				BaseType:     "String",
				Position:     3,
				Comment:      "User tags",
				IsNullable:   false,
				IsArray:      true,
				DefaultKind:  "",
				DefaultValue: "",
			},
			{
				Name:         "created_at",
				Type:         "DateTime",
				BaseType:     "DateTime",
				Position:     4,
				Comment:      "Creation timestamp",
				IsNullable:   false,
				IsArray:      false,
				DefaultKind:  "DEFAULT",
				DefaultValue: "now()",
			},
		},
		SortingKey: []string{"id", "created_at"},
	}

	// Test table structure
	assert.Equal(t, "users", table.Name)
	assert.Equal(t, "test", table.Database)
	assert.Equal(t, "User accounts table", table.Comment)
	assert.Len(t, table.Columns, 4)
	assert.Equal(t, []string{"id", "created_at"}, table.SortingKey)

	// Test column structure
	idColumn := table.Columns[0]
	assert.Equal(t, "id", idColumn.Name)
	assert.Equal(t, "UInt64", idColumn.Type)
	assert.Equal(t, "UInt64", idColumn.BaseType)
	assert.Equal(t, uint64(1), idColumn.Position)
	assert.False(t, idColumn.IsNullable)
	assert.False(t, idColumn.IsArray)

	nameColumn := table.Columns[1]
	assert.Equal(t, "name", nameColumn.Name)
	assert.Equal(t, "Nullable(String)", nameColumn.Type)
	assert.Equal(t, "String", nameColumn.BaseType)
	assert.True(t, nameColumn.IsNullable)
	assert.False(t, nameColumn.IsArray)
	assert.Equal(t, "DEFAULT", nameColumn.DefaultKind)
	assert.Equal(t, "'Anonymous'", nameColumn.DefaultValue)

	tagsColumn := table.Columns[2]
	assert.Equal(t, "tags", tagsColumn.Name)
	assert.Equal(t, "Array(String)", tagsColumn.Type)
	assert.Equal(t, "String", tagsColumn.BaseType)
	assert.False(t, tagsColumn.IsNullable)
	assert.True(t, tagsColumn.IsArray)

	createdAtColumn := table.Columns[3]
	assert.Equal(t, "created_at", createdAtColumn.Name)
	assert.Equal(t, "DateTime", createdAtColumn.Type)
	assert.Equal(t, "DateTime", createdAtColumn.BaseType)
	assert.False(t, createdAtColumn.IsNullable)
	assert.False(t, createdAtColumn.IsArray)
	assert.Equal(t, "DEFAULT", createdAtColumn.DefaultKind)
	assert.Equal(t, "now()", createdAtColumn.DefaultValue)
}

func TestNewService(t *testing.T) {
	log := logrus.New()
	dsn := "clickhouse://localhost:9000/test"

	svc := NewService(dsn, log)

	require.NotNil(t, svc)

	// Type assertion to access private fields for testing
	s, ok := svc.(*service)
	require.True(t, ok)

	assert.Equal(t, dsn, s.dsn)
	assert.NotNil(t, s.log)
}

func TestGetTablesClickHouseRoundTrip(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_TEST_DSN for the schema integration test")
	}
	ctx := context.Background()
	opts, err := clickhouse.ParseDSN(dsn)
	require.NoError(t, err)
	conn, err := clickhouse.Open(opts)
	require.NoError(t, err)
	defer conn.Close()

	for _, statement := range []string{
		"DROP DATABASE IF EXISTS get_tables_a",
		"DROP DATABASE IF EXISTS get_tables_b",
		"CREATE DATABASE get_tables_a",
		"CREATE DATABASE get_tables_b",
		`CREATE TABLE get_tables_b.events_local (
			z UInt32 COMMENT 'it''s first', a Nullable(String), d Date DEFAULT today(), raw String EPHEMERAL '', t Array(UInt8) ALIAS [1],
			PROJECTION by_d (SELECT * ORDER BY d), PROJECTION by_a (SELECT * ORDER BY z, a)
		) ENGINE = MergeTree ORDER BY (z, ifNull(a, ''))`,
		"CREATE TABLE get_tables_a.events AS get_tables_b.events_local ENGINE = Distributed(default, get_tables_b, events_local, z) COMMENT 'All events'",
		"CREATE TABLE get_tables_b.events (other UInt8) ENGINE = MergeTree ORDER BY other",
		"CREATE TABLE get_tables_a.log (line String) ENGINE = Memory",
	} {
		require.NoError(t, conn.Exec(ctx, statement), statement)
	}
	defer conn.Exec(ctx, "DROP DATABASE get_tables_a")
	defer conn.Exec(ctx, "DROP DATABASE get_tables_b")

	s := NewService(dsn, logrus.New())
	require.NoError(t, s.Connect(ctx))
	defer s.Close()

	// Both databases have a table named events.
	tables, err := s.GetTables(ctx, []TableName{
		{Database: "get_tables_b", Table: "events"},
		{Database: "get_tables_a", Table: "log"},
		{Database: "get_tables_a", Table: "missing"},
		{Database: "get_tables_a", Table: "events"},
	})
	require.NoError(t, err)

	assert.Equal(t, []*Table{
		{
			Name: "events", Database: "get_tables_b", SortingKey: []string{"other"},
			Columns: []Column{{Name: "other", Type: "UInt8", BaseType: "UInt8", Position: 1}},
		},
		{Name: "log", Database: "get_tables_a", Columns: []Column{{Name: "line", Type: "String", BaseType: "String", Position: 1}}},
		{Name: "missing", Database: "get_tables_a"},
		{
			Name: "events", Database: "get_tables_a", Comment: "All events", SortingKey: []string{"z", "ifNull(a, '')"},
			Columns: []Column{
				{Name: "z", Type: "UInt32", BaseType: "UInt32", Comment: "it's first", Position: 1},
				{Name: "a", Type: "Nullable(String)", BaseType: "String", IsNullable: true, Position: 2},
				{Name: "d", Type: "Date", BaseType: "Date", DefaultKind: "DEFAULT", DefaultValue: "today()", Position: 3},
				{Name: "t", Type: "Array(UInt8)", BaseType: "UInt8", IsArray: true, DefaultKind: "ALIAS", DefaultValue: "[1]", Position: 5},
			},
			Projections: []Projection{
				{Name: "by_a", OrderByKey: []string{"z", "a"}, Type: "Normal"},
				{Name: "by_d", OrderByKey: []string{"d"}, Type: "Normal"},
			},
		},
	}, tables)
}

func TestColumnProperties(t *testing.T) {
	tests := []struct {
		name      string
		column    Column
		checkFunc func(t *testing.T, col Column)
	}{
		{
			name: "Simple column",
			column: Column{
				Name:     "simple_col",
				Type:     "Int32",
				BaseType: "Int32",
				Position: 1,
			},
			checkFunc: func(t *testing.T, col Column) {
				assert.False(t, col.IsNullable)
				assert.False(t, col.IsArray)
				assert.Equal(t, "Int32", col.BaseType)
			},
		},
		{
			name: "Nullable column",
			column: Column{
				Name:       "nullable_col",
				Type:       "Nullable(String)",
				BaseType:   "String",
				Position:   2,
				IsNullable: true,
			},
			checkFunc: func(t *testing.T, col Column) {
				assert.True(t, col.IsNullable)
				assert.False(t, col.IsArray)
				assert.Equal(t, "String", col.BaseType)
			},
		},
		{
			name: "Array column",
			column: Column{
				Name:     "array_col",
				Type:     "Array(Float64)",
				BaseType: "Float64",
				Position: 3,
				IsArray:  true,
			},
			checkFunc: func(t *testing.T, col Column) {
				assert.False(t, col.IsNullable)
				assert.True(t, col.IsArray)
				assert.Equal(t, "Float64", col.BaseType)
			},
		},
		{
			name: "Column with default",
			column: Column{
				Name:         "default_col",
				Type:         "DateTime",
				BaseType:     "DateTime",
				Position:     4,
				DefaultKind:  "DEFAULT",
				DefaultValue: "now()",
			},
			checkFunc: func(t *testing.T, col Column) {
				assert.Equal(t, "DEFAULT", col.DefaultKind)
				assert.Equal(t, "now()", col.DefaultValue)
			},
		},
		{
			name: "Column with comment",
			column: Column{
				Name:     "commented_col",
				Type:     "String",
				BaseType: "String",
				Position: 5,
				Comment:  "This is a test column",
			},
			checkFunc: func(t *testing.T, col Column) {
				assert.Equal(t, "This is a test column", col.Comment)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.checkFunc(t, tt.column)
		})
	}
}
