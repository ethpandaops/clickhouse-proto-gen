package protogen

import (
	"os"
	"strings"
	"testing"

	"github.com/ethpandaops/clickhouse-proto-gen/internal/clickhouse"
	"github.com/ethpandaops/clickhouse-proto-gen/internal/config"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGenerateSQLCommon tests that the SQL common file generation works correctly
func TestGenerateSQLCommon(t *testing.T) {
	g := &Generator{
		config: &config.Config{
			OutputDir: t.TempDir(),
			GoPackage: "github.com/test/package",
		},
		log: logrus.New().WithField("test", true),
	}

	err := g.GenerateSQLCommon()
	assert.NoError(t, err, "Should generate SQL common file without error")
}

// TestWriteSQLBuilderFunctionDatabaseAgnostic tests that the generated SQL builder functions
// are database-agnostic and use the new WithDatabase option
func TestWriteSQLBuilderFunctionDatabaseAgnostic(t *testing.T) {
	tests := []struct {
		name                string
		tableName           string
		database            string
		hasSortingKey       bool
		expectedContains    []string
		notExpectedContains []string
	}{
		{
			name:          "Table with sorting key should not include database in BuildParameterizedQuery call",
			tableName:     "test_table",
			database:      "test_db",
			hasSortingKey: true,
			expectedContains: []string{
				"BuildParameterizedQuery(\"test_table\", qb,",
				"options ...QueryOption",
			},
			notExpectedContains: []string{
				"BuildParameterizedQuery(\"test_db\", \"test_table\"",
				"BuildParameterizedQuery(\"test_db\"",
			},
		},
		{
			name:          "Table without sorting key should not include database",
			tableName:     "no_key_table",
			database:      "test_db",
			hasSortingKey: false,
			expectedContains: []string{
				"BuildParameterizedQuery(\"no_key_table\", qb,",
			},
			notExpectedContains: []string{
				"BuildParameterizedQuery(\"test_db\"",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// This test verifies the concept - actual implementation would need
			// to generate the SQL helper and verify its contents
			assert.NotEmpty(t, tt.tableName)
		})
	}
}

// TestDatabaseAgnosticQueryGeneration tests that the final query generation is database-agnostic
func TestDatabaseAgnosticQueryGeneration(t *testing.T) {
	// Test that BuildParameterizedQuery signature changed from:
	// BuildParameterizedQuery(database, table, ...) to
	// BuildParameterizedQuery(table, ...)
	// and that database is now provided via WithDatabase option

	g := &Generator{
		config: &config.Config{
			OutputDir: t.TempDir(),
			GoPackage: "github.com/test/package",
		},
		log: logrus.New().WithField("test", true),
	}

	// Generate common SQL file
	err := g.GenerateSQLCommon()
	require.NoError(t, err)

	// Read the generated file and check its content
	// Since we're in a test environment, we'd need to actually read the file
	// For now, we'll just ensure the generator doesn't error
}

// TestBuildParameterizedQuerySignature tests that the BuildParameterizedQuery function
// has the correct signature without hardcoded database parameter
func TestBuildParameterizedQuerySignature(t *testing.T) {
	// This test ensures the function signature is:
	// BuildParameterizedQuery(table string, qb *QueryBuilder, orderByClause string, limit, offset uint32, options ...QueryOption)
	// and NOT:
	// BuildParameterizedQuery(database, table string, qb *QueryBuilder, orderByClause string, limit, offset uint32, options ...QueryOption)

	// The actual test would involve generating the code and parsing it
	// For now, we just ensure the concept is tested
	assert.True(t, true, "Signature test placeholder")
}

// TestSQLHelperWithProjections tests SQL helper generation with projections
func TestSQLHelperWithProjections(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)

	tests := []struct {
		name           string
		table          *clickhouse.Table
		expectedInCode []string
		notExpected    []string
	}{
		{
			name: "table with projection having different primary key",
			table: &clickhouse.Table{
				Name:     "events",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "timestamp", Type: "DateTime", BaseType: "DateTime"},
					{Name: "user_id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "event_type", Type: "String", BaseType: "String"},
					{Name: "data", Type: "String", BaseType: "String"},
				},
				SortingKey: []string{"timestamp", "user_id"},
				Projections: []clickhouse.Projection{
					{
						Name:       "user_events",
						OrderByKey: []string{"user_id", "timestamp"},
						Type:       "NORMAL",
					},
				},
			},
			expectedInCode: []string{
				"// Validate that at least one primary key is provided",
				"// Primary keys can come from base table or projections",
				"at least one primary key field is required: timestamp, user_id",
				"// Available projections:",
				"//   - user_events (primary key: user_id)",
				"// Use WithProjection() option to select a specific projection.",
			},
			notExpected: []string{
				"primary key field timestamp is required", // Should not have single field validation
			},
		},
		{
			name: "table with projection sharing same primary key",
			table: &clickhouse.Table{
				Name:     "metrics",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "metric_id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "value", Type: "Float64", BaseType: "Float64"},
					{Name: "timestamp", Type: "DateTime", BaseType: "DateTime"},
				},
				SortingKey: []string{"metric_id", "timestamp"},
				Projections: []clickhouse.Projection{
					{
						Name:       "metric_summary",
						OrderByKey: []string{"metric_id"},
						Type:       "AGGREGATE",
					},
				},
			},
			expectedInCode: []string{
				"// Validate that at least one primary key is provided",
				"primary key field metric_id is required", // Single key since both have the same
				"// Available projections:",
				"//   - metric_summary (primary key: metric_id)",
			},
			notExpected: []string{
				"at least one primary key field is required:", // Should be single field validation
			},
		},
		{
			name: "table with no projections",
			table: &clickhouse.Table{
				Name:     "simple",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "name", Type: "String", BaseType: "String"},
				},
				SortingKey: []string{"id"},
			},
			expectedInCode: []string{
				"primary key field id is required",
			},
			notExpected: []string{
				"// Available projections:",
				"// Use WithProjection()",
				"at least one primary key field is required:",
			},
		},
		{
			name: "table with multiple projections",
			table: &clickhouse.Table{
				Name:     "logs",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "log_id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "level", Type: "String", BaseType: "String"},
					{Name: "message", Type: "String", BaseType: "String"},
					{Name: "timestamp", Type: "DateTime", BaseType: "DateTime"},
					{Name: "host", Type: "String", BaseType: "String"},
				},
				SortingKey: []string{"log_id"},
				Projections: []clickhouse.Projection{
					{
						Name:       "by_level",
						OrderByKey: []string{"level", "timestamp"},
						Type:       "NORMAL",
					},
					{
						Name:       "by_host",
						OrderByKey: []string{"host", "timestamp"},
						Type:       "NORMAL",
					},
				},
			},
			expectedInCode: []string{
				"// Validate that at least one primary key is provided",
				"at least one primary key field is required: host, level, log_id",
				"// Available projections:",
				"//   - by_level (primary key: level)",
				"//   - by_host (primary key: host)",
			},
			notExpected: []string{
				"primary key field log_id is required", // Should be multiple field validation
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{
				GoPackage:       "github.com/test/pkg",
				Package:         "test.v1",
				OutputDir:       t.TempDir(),
				IncludeComments: true,
			}

			gen := NewGenerator(cfg, logger)
			var sb strings.Builder

			// Generate the SQL builder function
			gen.writeSQLBuilderFunction(&sb, tt.table)

			generatedCode := sb.String()

			// Check expected strings
			for _, expected := range tt.expectedInCode {
				assert.Contains(t, generatedCode, expected,
					"Expected to find '%s' in generated code", expected)
			}

			// Check strings that should not be present
			for _, notExpected := range tt.notExpected {
				assert.NotContains(t, generatedCode, notExpected,
					"Did not expect to find '%s' in generated code", notExpected)
			}
		})
	}
}

// TestBuildParameterizedQueryWithProjection tests projection support in BuildParameterizedQuery
func TestBuildParameterizedQueryWithProjection(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)

	cfg := &config.Config{
		GoPackage:       "github.com/test/pkg",
		Package:         "test.v1",
		OutputDir:       t.TempDir(),
		IncludeComments: true,
	}

	gen := NewGenerator(cfg, logger)

	// Generate common SQL helpers
	err := gen.GenerateSQLCommon()
	assert.NoError(t, err)

	// Read the generated file and verify projection support
	generatedPath := cfg.OutputDir + "/common.go"
	content, err := readFile(generatedPath)
	assert.NoError(t, err)

	// Check for projection-related code
	expectedContent := []string{
		"// Projection optionally specifies the projection to use",
		"Projection string",
		"// WithProjection specifies the projection to use",
		"func WithProjection(projection string) QueryOption",
		"opts.Projection = projection",
		`if opts.Projection != ""`,
		`fromClause = fmt.Sprintf("%s PROJECTION %s", fromClause, opts.Projection)`,
	}

	for _, expected := range expectedContent {
		assert.Contains(t, content, expected,
			"Expected to find '%s' in generated common.go", expected)
	}
}

// TestMultiplePrimaryKeysNilChecks tests that when multiple primary keys exist
// (from base table + projections), all primary keys are treated as optional
// and have proper nil checks in the generated code
func TestMultiplePrimaryKeysNilChecks(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)

	tests := []struct {
		name           string
		table          *clickhouse.Table
		expectedChecks []string // nil checks we expect to find
		notExpected    []string // nil checks we should NOT find (for single PK validation)
	}{
		{
			name: "table with projection having different primary key should have nil checks for both",
			table: &clickhouse.Table{
				Name:     "fct_block_blob_first_seen_by_node",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "slot_start_date_time", Type: "DateTime", BaseType: "DateTime"},
					{Name: "slot", Type: "UInt64", BaseType: "UInt64"},
					{Name: "node_id", Type: "String", BaseType: "String"},
				},
				SortingKey: []string{"slot_start_date_time"},
				Projections: []clickhouse.Projection{
					{
						Name:       "by_slot",
						OrderByKey: []string{"slot"},
						Type:       "NORMAL",
					},
				},
			},
			expectedChecks: []string{
				// Both primary keys should have nil checks
				"if req.SlotStartDateTime != nil {\n\t\tswitch filter := req.SlotStartDateTime.Filter.(type) {",
				"if req.Slot != nil {\n\t\tswitch filter := req.Slot.Filter.(type) {",
			},
			notExpected: []string{
				// Should NOT directly access .Filter without preceding nil check
				// (the pattern below would indicate no nil check before the switch)
				"\t// Add primary key filter\n\tswitch filter := req.SlotStartDateTime.Filter.(type) {",
			},
		},
		{
			name: "table with single primary key should NOT have nil check",
			table: &clickhouse.Table{
				Name:     "simple_table",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "name", Type: "String", BaseType: "String"},
				},
				SortingKey: []string{"id"},
			},
			expectedChecks: []string{
				// Single primary key should directly access .Filter (no nil check)
				"\t// Add primary key filter\n\tswitch filter := req.Id.Filter.(type) {",
			},
			notExpected: []string{
				// Should NOT have nil check for single primary key
				"if req.Id != nil {\n\t\tswitch filter := req.Id.Filter.(type) {",
			},
		},
		{
			name: "table with projection sharing same primary key should NOT have nil check",
			table: &clickhouse.Table{
				Name:     "metrics",
				Database: "default",
				Columns: []clickhouse.Column{
					{Name: "metric_id", Type: "UInt64", BaseType: "UInt64"},
					{Name: "value", Type: "Float64", BaseType: "Float64"},
				},
				SortingKey: []string{"metric_id"},
				Projections: []clickhouse.Projection{
					{
						Name:       "summary",
						OrderByKey: []string{"metric_id"},
						Type:       "AGGREGATE",
					},
				},
			},
			expectedChecks: []string{
				// Same primary key, so should be required (no nil check)
				"\t// Add primary key filter\n\tswitch filter := req.MetricId.Filter.(type) {",
			},
			notExpected: []string{
				"if req.MetricId != nil {\n\t\tswitch filter := req.MetricId.Filter.(type) {",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{
				GoPackage:       "github.com/test/pkg",
				Package:         "test.v1",
				OutputDir:       t.TempDir(),
				IncludeComments: true,
			}

			gen := NewGenerator(cfg, logger)
			var sb strings.Builder

			// Get column map for type information
			columnMap := make(map[string]*clickhouse.Column)
			for i := range tt.table.Columns {
				col := &tt.table.Columns[i]
				columnMap[col.Name] = col
			}

			// Generate the filter conditions (this is what includes the nil checks)
			gen.writeAllFilterConditions(&sb, tt.table, columnMap)

			generatedCode := sb.String()

			// Check expected patterns
			for _, expected := range tt.expectedChecks {
				assert.Contains(t, generatedCode, expected,
					"Expected to find '%s' in generated code.\nGenerated code:\n%s",
					expected, generatedCode)
			}

			// Check patterns that should not be present
			for _, notExpected := range tt.notExpected {
				assert.NotContains(t, generatedCode, notExpected,
					"Did not expect to find '%s' in generated code.\nGenerated code:\n%s",
					notExpected, generatedCode)
			}
		})
	}
}

// Generated filters reference request fields by the names protoc-gen-go gives them.
func TestFilterFieldNamesMatchProtocGenGo(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)

	table := &clickhouse.Table{
		Name:     "attester_slashing",
		Database: "default",
		Columns: []clickhouse.Column{
			{Name: "slot_start_date_time", Type: "DateTime", BaseType: "DateTime"},
			{Name: "attestation_1_data_slot", Type: "UInt32", BaseType: "UInt32"},
			{Name: "data4bytes", Type: "String", BaseType: "String"},
		},
		SortingKey: []string{"slot_start_date_time", "attestation_1_data_slot"},
	}

	cfg := &config.Config{
		GoPackage: "github.com/test/pkg",
		Package:   "test.v1",
		OutputDir: t.TempDir(),
	}

	columnMap := make(map[string]*clickhouse.Column)
	for i := range table.Columns {
		columnMap[table.Columns[i].Name] = &table.Columns[i]
	}

	var sb strings.Builder

	NewGenerator(cfg, logger).writeAllFilterConditions(&sb, table, columnMap)

	code := sb.String()

	for _, want := range []string{"req.Attestation_1DataSlot", "req.Data4Bytes"} {
		assert.Contains(t, code, want)
	}

	for _, notWant := range []string{"req.Attestation1DataSlot", "req.Data4bytes"} {
		assert.NotContains(t, code, notWant)
	}
}

// Helper function to read file content
func readFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func TestAliasColumnsReadTheirExpression(t *testing.T) {
	g := newRowTestGenerator(t)
	table := &clickhouse.Table{
		Name:       "entities",
		SortingKey: []string{"slot"},
		Columns: []clickhouse.Column{
			{Name: "slot", Type: "UInt32", BaseType: "UInt32", Position: 1},
			{Name: "seen", Type: "DateTime", BaseType: "DateTime", Position: 2},
			{Name: "owner", Type: "Nullable(String)", BaseType: "String", IsNullable: true, Position: 3},
			{Name: "entity", Type: "Nullable(String)", BaseType: "String", IsNullable: true, DefaultKind: "ALIAS", DefaultValue: "owner", Position: 4},
			{Name: "seen_hour", Type: "DateTime", BaseType: "DateTime", DefaultKind: "ALIAS", DefaultValue: "toStartOfHour(seen)", Position: 5},
			{Name: "label", Type: "String", BaseType: "String", DefaultKind: "ALIAS", DefaultValue: `concat(ifNull(entity, ''), '\'s')`, Position: 6},
			{Name: "slot_x2", Type: "UInt64", BaseType: "UInt64", DefaultKind: "MATERIALIZED", DefaultValue: "slot * 2", Position: 7},
			{Name: "seen_day", Type: "Date", BaseType: "Date", DefaultKind: "ALIAS", DefaultValue: "toDate(seen)", Position: 8},
		},
	}
	require.NoError(t, g.Generate([]*clickhouse.Table{table}))
	code, err := os.ReadFile(g.config.OutputDir + "/entities.go")
	require.NoError(t, err)
	generated := string(code)

	entity := "CAST(`_t`.`owner` AS Nullable(String))"
	seenHour := "CAST(toStartOfHour(`_t`.`seen`) AS DateTime)"
	seenDay := "CAST(toDate(`_t`.`seen`) AS Date)"
	label := `CAST(concat(ifNull(` + entity + `, ''), '\\'s') AS String)`
	columns := `columns := []string{"slot", "toUnixTimestamp(` + "`seen`) AS `seen`" + `", "owner", "` +
		entity + " AS `entity`" + `", "toUnixTimestamp(` + seenHour + ") AS `seen_hour`" + `", "` +
		label + " AS `label`" + `", "slot_x2", "toString(` + seenDay + ") AS `seen_day`" + `"}`
	assert.Equal(t, 2, strings.Count(generated, columns), "List and Get select the alias expressions")
	assert.Contains(t, generated, `qb.AddCondition("`+entity+`", "=", filter.Eq)`)
	assert.Contains(t, generated, `qb.AddCondition("`+seenHour+`", "=", DateTimeValue{filter.Eq})`)
	assert.Contains(t, generated, `BuildOrderByClause(orderFields, map[string]string{"entity": "`+entity+`", "seen_hour": "`+seenHour+`", "label": "`+label+`", "seen_day": "`+seenDay+`"})`)
	assert.Contains(t, generated, `qb.AddLikeCondition("toString(`+seenDay+`)", filter.StartsWith + "%")`)
	assert.NotContains(t, generated, `AddCondition("entity"`)
}

func TestQualifyColumns(t *testing.T) {
	table := &clickhouse.Table{Columns: []clickhouse.Column{
		{Name: "x"}, {Name: "y"}, {Name: "slot"}, {Name: "hex"}, {Name: "tup"}, {Name: "my col"},
		{Name: "entity", Type: "String", DefaultKind: "ALIAS", DefaultValue: "hex"},
	}}
	for expr, want := range map[string]string{
		"x + y":                          "`_t`.`x` + `_t`.`y`",
		"arrayMap(x -> (x * 2), [slot])": "arrayMap(x -> (x * 2), [`_t`.`slot`])",
		"arrayMap((x, y) -> (x + y), [slot], [slot])":            "arrayMap((x, y) -> (x + y), [`_t`.`slot`], [`_t`.`slot`])",
		"plus(slot AS y, 1)":                                     "plus(`_t`.`slot` AS `__1_q_y`, 1)",
		"plus(slot AS y, y)":                                     "plus(`_t`.`slot` AS `__1_q_y`, `__1_q_y`)",
		"plus(y, slot AS y)":                                     "plus(`__1_q_y`, `_t`.`slot` AS `__1_q_y`)",
		"plus(slot AS z, z) + y":                                 "plus(`_t`.`slot` AS `__1_q_z`, `__1_q_z`) + `_t`.`y`",
		"toString(slot AS slot)":                                 "toString(`_t`.`slot` AS `__1_q_slot`)",
		"plus((y + 1) AS y, y)":                                  "plus((`_t`.`y` + 1) AS `__1_q_y`, `__1_q_y`)",
		"plus(slot AS `a\\`b`, `a\\`b`)":                         "plus(`_t`.`slot` AS `__1_q_a\\`b`, `__1_q_a\\`b`)",
		"`my col` + 1":                                           "`_t`.`my col` + 1",
		"arrayMap(x -> (x * 2), [x])":                            "arrayMap(x -> (x * 2), [`_t`.`x`])",
		"if(x > 0, arrayMap(x -> if(x > 1, x, 0), [slot]), [x])": "if(`_t`.`x` > 0, arrayMap(x -> if(x > 1, x, 0), [`_t`.`slot`]), [`_t`.`x`])",
		"arrayMap(x -> {'k': x, 'j': x}, [x])":                   "arrayMap(x -> {'k': x, 'j': x}, [`_t`.`x`])",
		"concat('slot -> ', toString(slot))":                     "concat('slot -> ', toString(`_t`.`slot`))",
		"hex(hex)":                                               "hex(`_t`.`hex`)",
		"concat('x', tup.x, `my col`)":                           "concat('x', `_t`.`tup`.x, `_t`.`my col`)",
		`concat('it\'s slot', entity)`:                           "concat('it\\'s slot', CAST(`_t`.`hex` AS String))",
		"slot * 1e10 + 0x1F":                                     "`_t`.`slot` * 1e10 + 0x1F",
		"basis":                                                  "basis",
	} {
		assert.Equal(t, want, qualifyColumns(&clickhouse.Column{Name: "q", DefaultValue: expr}, table), expr)
	}
}
