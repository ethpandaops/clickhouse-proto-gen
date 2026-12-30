// Package clickhouse provides types and utilities for interacting with ClickHouse databases
package clickhouse

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/sirupsen/logrus"
)

// Log field keys.
const (
	logFieldDatabase = "database"
	logFieldTable    = "table"

	// engineDistributed is the ClickHouse engine name for distributed tables.
	engineDistributed = "Distributed"
)

// Service defines the interface for ClickHouse operations
type Service interface {
	Connect(ctx context.Context) error
	Close() error
	ListTables(ctx context.Context, database string) ([]string, error)
	GetTables(ctx context.Context, names []TableName) ([]*Table, error)
}

type service struct {
	dsn  string
	conn driver.Conn
	log  logrus.FieldLogger
}

// NewService creates a new ClickHouse service
func NewService(dsn string, log logrus.FieldLogger) Service {
	return &service{
		dsn: dsn,
		log: log.WithField("component", "clickhouse"),
	}
}

func (s *service) Connect(ctx context.Context) error {
	options, err := clickhouse.ParseDSN(s.dsn)
	if err != nil {
		return fmt.Errorf("failed to parse DSN: %w", err)
	}

	conn, err := clickhouse.Open(options)
	if err != nil {
		return fmt.Errorf("failed to open connection: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		return fmt.Errorf("failed to ping database: %w", err)
	}

	s.conn = conn
	s.log.WithFields(logrus.Fields{
		logFieldDatabase: options.Auth.Database,
		"address":        options.Addr,
	}).Info("Connected to ClickHouse")

	return nil
}

func (s *service) Close() error {
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

func (s *service) ListTables(ctx context.Context, database string) ([]string, error) {
	query := `
		SELECT database || '.' || name AS full_name
		FROM system.tables
		WHERE database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
	`

	// Scope to a single database when one is supplied so callers don't
	// accidentally generate proto for every database in the instance.
	args := make([]any, 0, 1)
	if database != "" {
		query += " AND database = ?"
		args = append(args, database)
	}
	query += " ORDER BY database, name"

	rows, err := s.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query tables: %w", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			s.log.WithError(err).Warn("Failed to close rows")
		}
	}()

	tables := make([]string, 0, 100)
	for rows.Next() {
		var tableName string
		if err := rows.Scan(&tableName); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		tables = append(tables, tableName)
	}

	return tables, rows.Err()
}

// tableMetadata is the row of a table in system.tables.
type tableMetadata struct {
	comment, sortingKey, engine, engineFull string
}

// GetTables returns the tables in the order of names. It reads all of them with a few queries per database, since
// ClickHouse may be a slow round trip away.
func (s *service) GetTables(ctx context.Context, names []TableName) ([]*Table, error) {
	metadata, err := s.loadMetadata(ctx, names)
	if err != nil {
		return nil, err
	}

	// A Distributed table has its sorting key and projections in the local table it reads.
	underlying := make(map[TableName]TableName)
	for name, meta := range metadata {
		if meta.engine == engineDistributed {
			if local := s.extractUnderlyingTable(meta.engineFull); local != nil {
				underlying[name] = *local
			}
		}
	}
	locals := slices.Collect(maps.Values(underlying))

	localMetadata, err := s.loadMetadata(ctx, locals)
	if err != nil {
		return nil, err
	}

	columns, err := s.loadColumns(ctx, names)
	if err != nil {
		return nil, err
	}

	projections, err := s.loadProjections(ctx, slices.Concat(names, locals))
	if err != nil {
		s.log.WithError(err).Warn("Failed to get table projections")
		// Continue without projections as they're optional
	}

	tables := make([]*Table, 0, len(names))
	for _, name := range names {
		meta, ok := metadata[name]
		if !ok {
			s.log.WithFields(logrus.Fields{logFieldDatabase: name.Database, logFieldTable: name.Table}).Warn("Table not found")
		}

		sortingKey := meta.sortingKey
		if sortingKey == "" {
			sortingKey = localMetadata[underlying[name]].sortingKey
		}

		tables = append(tables, &Table{
			Name:        name.Table,
			Database:    name.Database,
			Comment:     meta.comment,
			Columns:     columns[name],
			SortingKey:  parseSortingKey(sortingKey),
			Projections: slices.Concat(projections[name], projections[underlying[name]]),
		})
	}

	return tables, nil
}

// query runs a query on a system table for the tables of each database, and calls scan for each row. The query takes
// the database and the table names. scan reads the row with the table's name first.
func (s *service) query(ctx context.Context, query string, names []TableName, scan func(database string, rows driver.Rows) error) error {
	byDatabase := make(map[string][]string)
	for _, name := range names {
		byDatabase[name.Database] = append(byDatabase[name.Database], name.Table)
	}

	for database, tables := range byDatabase {
		if err := s.queryDatabase(ctx, query, database, tables, scan); err != nil {
			return err
		}
	}

	return nil
}

func (s *service) queryDatabase(ctx context.Context, query, database string, tables []string, scan func(database string, rows driver.Rows) error) error {
	rows, err := s.conn.Query(ctx, query, database, tables)
	if err != nil {
		return err
	}
	defer func() {
		if err := rows.Close(); err != nil {
			s.log.WithError(err).Warn("Failed to close rows")
		}
	}()

	for rows.Next() {
		if err := scan(database, rows); err != nil {
			return err
		}
	}

	return rows.Err()
}

// loadMetadata loads the system.tables row of each table that exists.
func (s *service) loadMetadata(ctx context.Context, names []TableName) (map[TableName]tableMetadata, error) {
	metadata := make(map[TableName]tableMetadata, len(names))

	err := s.query(ctx, `
		SELECT name, comment, sorting_key, engine, engine_full
		FROM system.tables
		WHERE database = ? AND name IN ?
	`, names, func(database string, rows driver.Rows) error {
		var (
			table string
			meta  tableMetadata
		)
		if err := rows.Scan(&table, &meta.comment, &meta.sortingKey, &meta.engine, &meta.engineFull); err != nil {
			return err
		}
		metadata[TableName{Database: database, Table: table}] = meta

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query tables: %w", err)
	}

	return metadata, nil
}

// loadColumns loads the columns of each table, in order.
func (s *service) loadColumns(ctx context.Context, names []TableName) (map[TableName][]Column, error) {
	columns := make(map[TableName][]Column, len(names))

	err := s.query(ctx, `
		SELECT
			table,
			name,
			type,
			default_kind,
			default_expression,
			comment,
			position
		FROM system.columns
		WHERE database = ? AND table IN ? AND default_kind != 'EPHEMERAL'
		ORDER BY table, position
	`, names, func(database string, rows driver.Rows) error {
		var (
			table string
			col   Column
		)
		if err := rows.Scan(&table, &col.Name, &col.Type, &col.DefaultKind, &col.DefaultValue, &col.Comment, &col.Position); err != nil {
			return err
		}

		// Parse type information
		col.IsNullable = strings.HasPrefix(col.Type, "Nullable(")
		col.IsArray = strings.HasPrefix(col.Type, "Array(")
		col.BaseType = extractBaseType(col.Type)

		name := TableName{Database: database, Table: table}
		columns[name] = append(columns[name], col)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query columns: %w", err)
	}

	return columns, nil
}

// loadProjections loads the projections of each table, ordered by name.
func (s *service) loadProjections(ctx context.Context, names []TableName) (map[TableName][]Projection, error) {
	projections := make(map[TableName][]Projection)

	err := s.query(ctx, `
		SELECT table, name, sorting_key, type
		FROM system.projections
		WHERE database = ? AND table IN ?
		ORDER BY table, name
	`, names, func(database string, rows driver.Rows) error {
		var (
			table string
			proj  Projection
		)
		// The sorting_key is already an array of strings, no need to parse
		if err := rows.Scan(&table, &proj.Name, &proj.OrderByKey, &proj.Type); err != nil {
			return err
		}

		name := TableName{Database: database, Table: table}
		projections[name] = append(projections[name], proj)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query projections: %w", err)
	}

	return projections, nil
}

// extractUnderlyingTable parses the engine_full string for distributed tables
// Format: Distributed(cluster, database, table, [sharding_key])
func (s *service) extractUnderlyingTable(engineFull string) *TableName {
	if !strings.HasPrefix(engineFull, "Distributed(") {
		return nil
	}

	// Remove "Distributed(" prefix and trailing ")"
	content := strings.TrimPrefix(engineFull, "Distributed(")
	content = strings.TrimSuffix(content, ")")

	// Split by comma (handling potential commas in expressions)
	parts := splitDistributedArgs(content)
	if len(parts) < 3 {
		s.log.WithField("engine_full", engineFull).Warn("Invalid Distributed engine format")
		return nil
	}

	// Extract database and table (positions 1 and 2)
	database := strings.Trim(parts[1], " '\"")
	table := strings.Trim(parts[2], " '\"")

	return &TableName{
		Database: database,
		Table:    table,
	}
}

// splitDistributedArgs splits the Distributed engine arguments
// Handles potential commas within expressions
func splitDistributedArgs(args string) []string {
	var result []string
	var current strings.Builder
	parenDepth := 0
	inString := false
	var stringChar rune

	for _, ch := range args {
		switch ch {
		case '\'', '"':
			if !inString {
				inString = true
				stringChar = ch
			} else if ch == stringChar {
				inString = false
			}
			current.WriteRune(ch)
		case '(':
			if !inString {
				parenDepth++
			}
			current.WriteRune(ch)
		case ')':
			if !inString {
				parenDepth--
			}
			current.WriteRune(ch)
		case ',':
			if !inString && parenDepth == 0 {
				result = append(result, current.String())
				current.Reset()
			} else {
				current.WriteRune(ch)
			}
		default:
			current.WriteRune(ch)
		}
	}

	if current.Len() > 0 {
		result = append(result, current.String())
	}

	return result
}

// DatabaseFromDSN extracts the database name from a ClickHouse DSN.
// It returns "default" when the DSN omits the database or cannot be parsed.
func DatabaseFromDSN(dsn string) string {
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil || options.Auth.Database == "" {
		return "default"
	}

	return options.Auth.Database
}

func extractBaseType(clickhouseType string) string {
	// Recursively remove wrapper types (Array, Nullable, LowCardinality)
	// This handles nested cases like Array(Nullable(UInt64))
	for {
		stripped := false

		// Remove Nullable wrapper
		if after, ok := strings.CutPrefix(clickhouseType, "Nullable("); ok {
			clickhouseType = after
			clickhouseType = strings.TrimSuffix(clickhouseType, ")")
			stripped = true
		}

		// Remove Array wrapper
		if after, ok := strings.CutPrefix(clickhouseType, "Array("); ok {
			clickhouseType = after
			clickhouseType = strings.TrimSuffix(clickhouseType, ")")
			stripped = true
		}

		// Remove LowCardinality wrapper
		if after, ok := strings.CutPrefix(clickhouseType, "LowCardinality("); ok {
			clickhouseType = after
			clickhouseType = strings.TrimSuffix(clickhouseType, ")")
			stripped = true
		}

		// If nothing was stripped, we're done
		if !stripped {
			break
		}
	}

	// Extract base type (before parentheses for parameterized types like Decimal(18,2))
	if idx := strings.Index(clickhouseType, "("); idx > 0 {
		return clickhouseType[:idx]
	}

	return clickhouseType
}

// parseSortingKey parses the sorting key expression from ClickHouse
// It handles expressions like "column1, column2", "column1 ASC, column2 DESC",
// and function expressions like "rank, ifNull(expiry_policy, ”)"
func parseSortingKey(sortingKey string) []string {
	if sortingKey == "" {
		return nil
	}

	// Split by comma, but respect parentheses nesting
	// (e.g., "rank, ifNull(expiry_policy, '')" should split into ["rank", "ifNull(expiry_policy, '')"])
	parts := splitSortingKeyParts(sortingKey)
	columns := make([]string, 0, len(parts))

	for _, part := range parts {
		part = strings.TrimSpace(part)
		// Remove ASC/DESC modifiers
		part = strings.TrimSuffix(strings.TrimSuffix(part, " ASC"), " DESC")

		// Strip outer tuple parentheses (e.g., "(id)" -> "id") but NOT function calls.
		// Tuple parens start with '(' immediately, function calls have a name before '('.
		if len(part) >= 2 && part[0] == '(' && part[len(part)-1] == ')' {
			part = part[1 : len(part)-1]
		}

		if part != "" {
			columns = append(columns, part)
		}
	}

	return columns
}

// splitSortingKeyParts splits a sorting key string by commas while respecting
// parentheses nesting. Commas inside function calls are not treated as separators.
func splitSortingKeyParts(s string) []string {
	parts := make([]string, 0, 4)
	depth := 0
	start := 0

	for i, ch := range s {
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}

	// Add the last part
	if start < len(s) {
		parts = append(parts, s[start:])
	}

	return parts
}
