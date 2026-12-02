// Package protogen handles the generation of Protocol Buffer schemas from ClickHouse tables
package protogen

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ethpandaops/clickhouse-proto-gen/internal/clickhouse"
	"github.com/ethpandaops/clickhouse-proto-gen/internal/config"
	"github.com/sirupsen/logrus"
)

// ClickHouse type constants
const (
	typeInt8        = "Int8"
	typeInt16       = "Int16"
	typeInt32       = "Int32"
	typeInt64       = "Int64"
	typeInt128      = "Int128"
	typeInt256      = "Int256"
	typeUInt8       = "UInt8"
	typeUInt16      = "UInt16"
	typeUInt32      = "UInt32"
	typeUInt64      = "UInt64"
	typeUInt128     = "UInt128"
	typeUInt256     = "UInt256"
	typeFloat32     = "Float32"
	typeFloat64     = "Float64"
	typeBool        = "Bool"
	typeFixedString = "FixedString"
	typeUUID        = "UUID"
	typeIPv4        = "IPv4"
	typeIPv6        = "IPv6"
	typeJSON        = "JSON"
	typeEnum8       = "Enum8"
	typeEnum16      = "Enum16"
	typeMap         = "Map"
)

// Log field keys.
const (
	logFieldTable = "table"
	logFieldField = "field"
)

// List request pagination fields use fixed numbers above every column and
// companion field, so adding a column never renumbers them.
const (
	pageSizeFieldNumber  = 300001
	pageTokenFieldNumber = 300002
	orderByFieldNumber   = 300003
)

// Generator creates protobuf files from ClickHouse tables
type Generator struct {
	config     *config.Config
	typeMapper *TypeMapper
	log        logrus.FieldLogger
}

// shouldGenerateAPI determines if a table should have HTTP API endpoints
func (g *Generator) shouldGenerateAPI(tableName string) bool {
	// If API generation is disabled, don't generate HTTP annotations
	if !g.config.EnableAPI {
		return false
	}

	// If no prefixes specified, generate API for all tables
	if len(g.config.APITablePrefixes) == 0 {
		return true
	}

	// Check if table matches any allowed prefix
	for _, prefix := range g.config.APITablePrefixes {
		if strings.HasPrefix(tableName, prefix) {
			return true
		}
	}

	// Table doesn't match any prefix - skip API generation
	return false
}

// NewGenerator creates a new proto file generator
func NewGenerator(cfg *config.Config, log logrus.FieldLogger) *Generator {
	return &Generator{
		config:     cfg,
		typeMapper: NewTypeMapper(),
		log:        log.WithField("component", "generator"),
	}
}

// Generate creates proto files for the given tables
func (g *Generator) Generate(tables []*clickhouse.Table) error {
	for _, table := range tables {
		if err := validateFidelityFields(table); err != nil {
			return err
		}
	}
	// Validate conversion configuration
	g.validateConversionConfig(tables)

	// Ensure output directory exists
	if err := os.MkdirAll(g.config.OutputDir, 0o750); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	// Always generate common.proto for service support
	if err := g.GenerateCommonProto(); err != nil {
		return fmt.Errorf("failed to generate common.proto: %w", err)
	}

	// Generate clickhouse/annotations.proto for custom field options
	if err := g.GenerateAnnotationsProto(); err != nil {
		return fmt.Errorf("failed to generate annotations.proto: %w", err)
	}

	// Generate separate file for each table (includes both message and service)
	for _, table := range tables {
		if err := g.generateTableFile(table); err != nil {
			g.log.WithError(err).WithFields(logrus.Fields{
				"database":    table.Database,
				logFieldTable: table.Name,
			}).Error("Failed to generate proto file")
			return err
		}
	}

	// Generate SQL helper files
	if err := g.GenerateSQLHelpers(tables); err != nil {
		return fmt.Errorf("failed to generate SQL helpers: %w", err)
	}

	// Generate scannable row struct files
	if err := g.GenerateRowHelpers(tables); err != nil {
		return fmt.Errorf("failed to generate row helpers: %w", err)
	}

	return nil
}

func (g *Generator) generateTableFile(table *clickhouse.Table) error {
	filename := filepath.Join(g.config.OutputDir,
		fmt.Sprintf("%s.proto", strings.ToLower(table.Name)))

	var sb strings.Builder

	// Check if this table needs wrapper types
	needsWrapper := g.checkNeedsWrapper([]*clickhouse.Table{table})
	// Check if service generation will need additional imports
	hasService := len(table.SortingKey) > 0
	g.writeTableHeader(&sb, needsWrapper, hasService, table)

	// Write the message definition
	g.writeMessage(&sb, table)

	// Write service definitions if table has sorting keys
	if hasService {
		g.writeServiceDefinitions(&sb, table)
	}

	return g.writeFile(filename, sb.String())
}

func (g *Generator) checkNeedsWrapper(tables []*clickhouse.Table) bool {
	for _, table := range tables {
		// Check if nullable columns in the main message need wrappers
		if g.tableNeedsWrapperForMessage(table) {
			return true
		}

		// Check if service request messages need wrappers
		if g.tableNeedsWrapperForService(table) {
			return true
		}
	}
	return false
}

// tableNeedsWrapperForMessage checks if a table's nullable columns need wrapper types
func (g *Generator) tableNeedsWrapperForMessage(table *clickhouse.Table) bool {
	for _, column := range table.Columns {
		if column.IsNullable && !column.IsArray {
			// Check if the type would use a wrapper
			protoType := g.typeMapper.mapBaseType(column.BaseType, column.Type)
			if g.typeMapper.getWrapperType(protoType) != "" {
				return true
			}
		}
	}
	return false
}

// tableNeedsWrapperForService checks if a table's service definitions need wrapper types
func (g *Generator) tableNeedsWrapperForService(table *clickhouse.Table) bool {
	// Service is generated when table has sorting keys
	if len(table.SortingKey) == 0 {
		return false
	}

	// Check all columns that will be in the request message
	for _, column := range table.Columns {
		// Skip arrays - they use repeated, not wrappers
		if column.IsArray {
			continue
		}

		// Check if this column will use a filter type
		filterType := g.typeMapper.GetFilterTypeForColumn(&column, table.Name, &g.config.Conversion)
		if filterType == "" {
			// No filter type available, will use wrapper type
			protoType := g.typeMapper.mapBaseType(column.BaseType, column.Type)
			if g.typeMapper.getWrapperType(protoType) != "" {
				return true
			}
		}
	}
	return false
}

func (g *Generator) writeTableHeader(sb *strings.Builder, needsWrapper, hasService bool, table *clickhouse.Table) {
	sb.WriteString("syntax = \"proto3\";\n\n")

	if g.config.Package != "" {
		fmt.Fprintf(sb, "package %s;\n", g.config.Package)
	}

	// Add imports
	if hasService {
		sb.WriteString("\nimport \"common.proto\";\n")
	}
	if needsWrapper {
		sb.WriteString("import \"google/protobuf/wrappers.proto\";\n")
	}

	// Add Google API annotations if this table has API endpoints
	if hasService && g.shouldGenerateAPI(table.Name) {
		sb.WriteString("import \"google/api/annotations.proto\";\n")
		sb.WriteString("import \"google/api/field_behavior.proto\";\n")
		// Always import annotations for uniform required_group handling
		sb.WriteString("import \"clickhouse/annotations.proto\";\n")
	}

	if g.config.GoPackage != "" {
		fmt.Fprintf(sb, "\noption go_package = \"%s\";\n", g.config.GoPackage)
	}
}

func (g *Generator) writeMessage(sb *strings.Builder, table *clickhouse.Table) {
	messageName := ToPascalCase(table.Name)

	// Write the table comment directly above the message: protoc only attaches a comment to the
	// message when no blank line separates them.
	sb.WriteString("\n")
	g.writeComment(sb, table.Comment, "")

	fmt.Fprintf(sb, "message %s {\n", messageName)

	// Process columns
	for _, column := range table.Columns {
		field, err := g.typeMapper.ConvertColumn(&column, table.Name, &g.config.Conversion)
		if err != nil {
			g.log.WithError(err).WithField("column", column.Name).Warn("Failed to convert column")
			continue
		}

		g.writeField(sb, field)
	}
	writeFidelityMessageFields(sb, table)

	sb.WriteString("}\n")
}

func (g *Generator) writeServiceDefinitions(sb *strings.Builder, table *clickhouse.Table) {
	if len(table.SortingKey) == 0 {
		// No sorting key, skip service generation
		return
	}

	messageName := ToPascalCase(table.Name)

	// Write request message
	fmt.Fprintf(sb, "\n// Request for listing %s records\n",
		table.Name)
	fmt.Fprintf(sb, "message List%sRequest {\n", messageName)

	fieldNumber := 1

	// Get column info for sorting keys
	columnMap := make(map[string]*clickhouse.Column)
	for i := range table.Columns {
		col := &table.Columns[i]
		columnMap[col.Name] = col
	}

	// Track which columns have been processed
	processedColumns := make(map[string]bool)

	// Process primary key (first sorting column) - REQUIRED
	if len(table.SortingKey) > 0 {
		fieldNumber = g.writePrimaryKeyField(sb, table.SortingKey[0], columnMap, processedColumns, fieldNumber, table)
	}

	// Process remaining sorting columns - OPTIONAL
	for i := 1; i < len(table.SortingKey); i++ {
		fieldNumber = g.writeSortingKeyField(sb, table.SortingKey[i], columnMap, processedColumns, fieldNumber, i+1, table.Name)
	}

	// Process all other columns - OPTIONAL
	g.writeRemainingColumnFilters(sb, table, processedColumns, fieldNumber)

	// Add pagination fields (AIP-132 standard)
	fmt.Fprintf(sb, "\n  // The maximum number of %s to return.\n", table.Name)
	fmt.Fprintf(sb, "  // If unspecified, at most 100 items will be returned.\n")
	fmt.Fprintf(sb, "  // The maximum value is %d; values above %d will be coerced to %d.\n", g.config.MaxPageSize, g.config.MaxPageSize, g.config.MaxPageSize)
	if g.shouldGenerateAPI(table.Name) {
		fmt.Fprintf(sb, "  int32 page_size = %d [(google.api.field_behavior) = OPTIONAL];\n", pageSizeFieldNumber)
	} else {
		fmt.Fprintf(sb, "  int32 page_size = %d;\n", pageSizeFieldNumber)
	}

	fmt.Fprintf(sb, "  // A page token, received from a previous `List%s` call.\n", messageName)
	fmt.Fprintf(sb, "  // Provide this to retrieve the subsequent page.\n")
	if g.shouldGenerateAPI(table.Name) {
		fmt.Fprintf(sb, "  string page_token = %d [(google.api.field_behavior) = OPTIONAL];\n", pageTokenFieldNumber)
	} else {
		fmt.Fprintf(sb, "  string page_token = %d;\n", pageTokenFieldNumber)
	}

	fmt.Fprintf(sb, "  // The order of results. Format: comma-separated list of fields.\n")
	fmt.Fprintf(sb, "  // Example: \"foo,bar\" or \"foo desc,bar\" for descending order on foo.\n")
	fmt.Fprintf(sb, "  // If unspecified, results will be returned in the default order.\n")
	if g.shouldGenerateAPI(table.Name) {
		fmt.Fprintf(sb, "  string order_by = %d [(google.api.field_behavior) = OPTIONAL];\n", orderByFieldNumber)
	} else {
		fmt.Fprintf(sb, "  string order_by = %d;\n", orderByFieldNumber)
	}
	g.writeFidelityRequestFields(sb, table)
	sb.WriteString("}\n\n")

	// Write response message
	fmt.Fprintf(sb, "// Response for listing %s records\n",
		table.Name)
	fmt.Fprintf(sb, "message List%sResponse {\n", messageName)
	fmt.Fprintf(sb, "  // The list of %s.\n", table.Name)
	fmt.Fprintf(sb, "  repeated %s %s = 1;\n", messageName, strings.ToLower(table.Name))
	fmt.Fprintf(sb, "  // A token, which can be sent as `page_token` to retrieve the next page.\n")
	fmt.Fprintf(sb, "  // If this field is omitted, there are no subsequent pages.\n")
	fmt.Fprintf(sb, "  string next_page_token = 2;\n")
	sb.WriteString("}\n\n")

	// Write Get request message (takes only primary key)
	fmt.Fprintf(sb, "// Request for getting a single %s record by primary key\n",
		table.Name)
	fmt.Fprintf(sb, "message Get%sRequest {\n", messageName)

	// Add only the primary key field for Get request
	primaryKey := table.SortingKey[0]
	if column, exists := columnMap[primaryKey]; exists {
		primaryKeyField := SanitizeName(primaryKey)

		// Get the base proto type (not filter type) for the primary key
		protoType, _ := g.typeMapper.MapType(column, table.Name, &g.config.Conversion)

		// Write field comment if available
		if g.config.IncludeComments && column.Comment != "" {
			g.writeComment(sb, column.Comment, "  ")
		}

		// Primary key as a simple scalar value
		fmt.Fprintf(sb, "  %s %s = 1; // Primary key (required)\n", protoType, primaryKeyField)
		if hasNanoCompanion(column) {
			fmt.Fprintf(sb, "  // Exact alternative to the legacy microsecond key.\n  optional int64 %s_unix_nano = %d;\n", primaryKeyField, nanoFieldNumber(column))
		}
	}
	sb.WriteString("}\n\n")

	// Write Get response message
	fmt.Fprintf(sb, "// Response for getting a single %s record\n",
		table.Name)
	fmt.Fprintf(sb, "message Get%sResponse {\n", messageName)
	fmt.Fprintf(sb, "  %s item = 1;\n", messageName)
	sb.WriteString("}\n\n")

	// Write service definition with both List and Get
	fmt.Fprintf(sb, "// Query %s data\n",
		table.Name)
	fmt.Fprintf(sb, "service %sService {\n", messageName)

	// Check if this table should have HTTP annotations
	if g.shouldGenerateAPI(table.Name) {
		// Generate List RPC WITH HTTP annotations
		g.writeListComment(sb, table)
		fmt.Fprintf(sb, "  rpc List(List%sRequest) returns (List%sResponse) {\n",
			messageName, messageName)
		fmt.Fprintf(sb, "    option (google.api.http) = {\n")
		fmt.Fprintf(sb, "      get: \"%s/%s\"\n", g.config.APIBasePath, table.Name)
		fmt.Fprintf(sb, "    };\n")
		fmt.Fprintf(sb, "  }\n")

		// Generate Get RPC WITH HTTP annotations
		primaryKey := table.SortingKey[0]
		primaryKeyField := SanitizeName(primaryKey)
		fmt.Fprintf(sb, "  // Get record | Retrieve a single record by %s\n",
			primaryKey)
		fmt.Fprintf(sb, "  rpc Get(Get%sRequest) returns (Get%sResponse) {\n",
			messageName, messageName)
		fmt.Fprintf(sb, "    option (google.api.http) = {\n")
		fmt.Fprintf(sb, "      get: \"%s/%s/{%s}\"\n", g.config.APIBasePath, table.Name, primaryKeyField)
		fmt.Fprintf(sb, "    };\n")
		fmt.Fprintf(sb, "  }\n")
	} else {
		// Generate List RPC WITHOUT HTTP annotations (basic gRPC only)
		g.writeListComment(sb, table)
		fmt.Fprintf(sb, "  rpc List(List%sRequest) returns (List%sResponse);\n",
			messageName, messageName)
		fmt.Fprintf(sb, "  // Get record | Retrieve a single record by primary key\n")
		fmt.Fprintf(sb, "  rpc Get(Get%sRequest) returns (Get%sResponse);\n",
			messageName, messageName)
	}

	sb.WriteString("}\n")
}

// writeListComment writes the List RPC comment as "summary | description". The description is
// the table comment when there is one, so generated API docs describe what the table holds.
func (g *Generator) writeListComment(sb *strings.Builder, table *clickhouse.Table) {
	description := "Retrieve paginated results with optional filtering"
	if g.config.IncludeComments && strings.TrimSpace(table.Comment) != "" {
		description = table.Comment
	}

	lines := strings.Split(strings.TrimSpace(description), "\n")
	lines[0] = "List records | " + lines[0]
	for _, line := range lines {
		if line = strings.TrimSpace(line); line != "" {
			fmt.Fprintf(sb, "  // %s\n", line)
		}
	}
}

// writePrimaryKeyField writes the primary key field for service request
func (g *Generator) writePrimaryKeyField(sb *strings.Builder, sortCol string, columnMap map[string]*clickhouse.Column, processedColumns map[string]bool, fieldNumber int, table *clickhouse.Table) int {
	column, exists := columnMap[sortCol]
	if !exists {
		return fieldNumber
	}

	processedColumns[sortCol] = true

	// Collect projection alternative keys
	var projectionAlternatives []string
	for _, proj := range table.Projections {
		if len(proj.OrderByKey) > 0 && proj.OrderByKey[0] != sortCol {
			projectionAlternatives = append(projectionAlternatives, proj.OrderByKey[0])
		}
	}

	if hasNanoCompanion(column) {
		projectionAlternatives = append(projectionAlternatives, SanitizeName(sortCol)+"_unix_nano")
	}

	// Build comment with optional ClickHouse column comment and projection alternatives
	var comment string
	if len(projectionAlternatives) > 0 || hasNanoCompanion(column) {
		alternativesStr := strings.Join(projectionAlternatives, ", ")
		comment = fmt.Sprintf("Filter by %s (PRIMARY KEY - required unless using alternatives: %s)", sortCol, alternativesStr)
		if g.config.IncludeComments && column.Comment != "" {
			comment = fmt.Sprintf("Filter by %s - %s (PRIMARY KEY - required unless using alternatives: %s)", sortCol, column.Comment, alternativesStr)
		}
	} else {
		comment = fmt.Sprintf("Filter by %s (PRIMARY KEY - required)", sortCol)
		if g.config.IncludeComments && column.Comment != "" {
			comment = fmt.Sprintf("Filter by %s - %s (PRIMARY KEY - required)", sortCol, column.Comment)
		}
	}

	// Get the appropriate filter type based on column type and nullability
	filterType := g.typeMapper.GetFilterTypeForColumn(column, table.Name, &g.config.Conversion)

	//nolint:nestif // readable.
	if filterType != "" {
		fmt.Fprintf(sb, "  // %s\n", comment)
		if g.shouldGenerateAPI(table.Name) {
			// Always include required_group annotation for uniform handling
			// Mark as OPTIONAL when projections exist, REQUIRED otherwise
			if len(projectionAlternatives) > 0 || hasNanoCompanion(column) {
				fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL, (clickhouse.v1.required_group) = \"primary_key\"];\n",
					filterType, SanitizeName(sortCol), fieldNumber)
			} else {
				fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = REQUIRED, (clickhouse.v1.required_group) = \"primary_key\"];\n",
					filterType, SanitizeName(sortCol), fieldNumber)
			}
		} else {
			fmt.Fprintf(sb, "  %s %s = %d;\n", filterType, SanitizeName(sortCol), fieldNumber)
		}
		fieldNumber++
		fmt.Fprintf(sb, "\n")
	} else {
		// For types without filter support, use the proto type directly
		protoType := getProtoTypeForColumn(column)
		fmt.Fprintf(sb, "  // %s\n", comment)
		if g.shouldGenerateAPI(table.Name) {
			// Always include required_group annotation for uniform handling
			if len(projectionAlternatives) > 0 || hasNanoCompanion(column) {
				fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL, (clickhouse.v1.required_group) = \"primary_key\"];\n",
					protoType, SanitizeName(sortCol), fieldNumber)
			} else {
				fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = REQUIRED, (clickhouse.v1.required_group) = \"primary_key\"];\n",
					protoType, SanitizeName(sortCol), fieldNumber)
			}
		} else {
			fmt.Fprintf(sb, "  %s %s = %d;\n", protoType, SanitizeName(sortCol), fieldNumber)
		}
		fieldNumber++
		fmt.Fprintf(sb, "\n")
	}

	return fieldNumber
}

// writeSortingKeyField writes a non-primary sorting key field (optional) for service request
func (g *Generator) writeSortingKeyField(sb *strings.Builder, sortCol string, columnMap map[string]*clickhouse.Column, processedColumns map[string]bool, fieldNumber, orderPosition int, tableName string) int {
	column, exists := columnMap[sortCol]
	if !exists {
		return fieldNumber
	}

	processedColumns[sortCol] = true

	// Build comment with optional ClickHouse column comment
	comment := fmt.Sprintf("Filter by %s (ORDER BY column %d - optional)", sortCol, orderPosition)
	if g.config.IncludeComments && column.Comment != "" {
		comment = fmt.Sprintf("Filter by %s - %s (ORDER BY column %d - optional)", sortCol, column.Comment, orderPosition)
	}

	// Get the appropriate filter type based on column type and nullability
	filterType := g.typeMapper.GetFilterTypeForColumn(column, tableName, &g.config.Conversion)

	//nolint:nestif // readable.
	if filterType != "" {
		fmt.Fprintf(sb, "  // %s\n", comment)
		if g.shouldGenerateAPI(tableName) {
			fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL];\n", filterType, SanitizeName(sortCol), fieldNumber)
		} else {
			fmt.Fprintf(sb, "  %s %s = %d;\n", filterType, SanitizeName(sortCol), fieldNumber)
		}
		fieldNumber++
		fmt.Fprintf(sb, "\n")
	} else {
		// For types without filter support, use wrapper type for optional field
		wrapperType := g.typeMapper.getWrapperTypeForColumn(column)
		fmt.Fprintf(sb, "  // %s\n", comment)
		if g.shouldGenerateAPI(tableName) {
			// Don't add OPTIONAL to repeated fields - arrays are never null, just empty
			//nolint:gocritic // switch adds nothing here.
			if strings.HasPrefix(wrapperType, "repeated ") {
				fmt.Fprintf(sb, "  %s %s = %d;\n", wrapperType, SanitizeName(sortCol), fieldNumber)
			} else {
				fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL];\n", wrapperType, SanitizeName(sortCol), fieldNumber)
			}
		} else {
			fmt.Fprintf(sb, "  %s %s = %d;\n", wrapperType, SanitizeName(sortCol), fieldNumber)
		}
		fieldNumber++
		fmt.Fprintf(sb, "\n")
	}

	return fieldNumber
}

// writeRemainingColumnFilters writes filter fields for non-sorting columns
func (g *Generator) writeRemainingColumnFilters(sb *strings.Builder, table *clickhouse.Table, processedColumns map[string]bool, fieldNumber int) {
	// Get the base primary key for projection alternatives
	var basePrimaryKey string
	if len(table.SortingKey) > 0 {
		basePrimaryKey = table.SortingKey[0]
	}

	for _, column := range table.Columns {
		if processedColumns[column.Name] {
			continue // Already processed as sorting column
		}

		// Check if this column is a projection primary key
		projectionInfo := g.getProjectionInfo(table, column.Name)

		// Build comment with optional ClickHouse column comment
		var comment string
		if projectionInfo != nil {
			// This is a projection primary key - alternative to base primary key
			comment = fmt.Sprintf("Filter by %s (PROJECTION: %s - alternative to %s)", column.Name, projectionInfo.Name, basePrimaryKey)
			if g.config.IncludeComments && column.Comment != "" {
				comment = fmt.Sprintf("Filter by %s - %s (PROJECTION: %s - alternative to %s)", column.Name, column.Comment, projectionInfo.Name, basePrimaryKey)
			}
		} else {
			comment = fmt.Sprintf("Filter by %s (optional)", column.Name)
			if g.config.IncludeComments && column.Comment != "" {
				comment = fmt.Sprintf("Filter by %s - %s (optional)", column.Name, column.Comment)
			}
		}

		// Get the appropriate filter type based on column type and nullability
		filterType := g.typeMapper.GetFilterTypeForColumn(&column, table.Name, &g.config.Conversion)

		//nolint:nestif // readable.
		if filterType != "" {
			fmt.Fprintf(sb, "  // %s\n", comment)
			if g.shouldGenerateAPI(table.Name) {
				// Add projection annotations if this is a projection key
				if projectionInfo != nil {
					fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL, (clickhouse.v1.projection_name) = \"%s\", (clickhouse.v1.projection_alternative_for) = \"%s\", (clickhouse.v1.required_group) = \"primary_key\"];\n",
						filterType, SanitizeName(column.Name), fieldNumber, projectionInfo.Name, basePrimaryKey)
				} else {
					fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL];\n", filterType, SanitizeName(column.Name), fieldNumber)
				}
			} else {
				fmt.Fprintf(sb, "  %s %s = %d;\n", filterType, SanitizeName(column.Name), fieldNumber)
			}
			fieldNumber++
		} else {
			// For types without filter support, use wrapper type for optional field
			wrapperType := g.typeMapper.getWrapperTypeForColumn(&column)
			fmt.Fprintf(sb, "  // %s\n", comment)
			if g.shouldGenerateAPI(table.Name) {
				// Don't add OPTIONAL to repeated fields - arrays are never null, just empty
				//nolint:gocritic // switch adds nothing here.
				if strings.HasPrefix(wrapperType, "repeated ") {
					fmt.Fprintf(sb, "  %s %s = %d;\n", wrapperType, SanitizeName(column.Name), fieldNumber)
				} else if projectionInfo != nil {
					fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL, (clickhouse.v1.projection_name) = \"%s\", (clickhouse.v1.projection_alternative_for) = \"%s\", (clickhouse.v1.required_group) = \"primary_key\"];\n",
						wrapperType, SanitizeName(column.Name), fieldNumber, projectionInfo.Name, basePrimaryKey)
				} else {
					fmt.Fprintf(sb, "  %s %s = %d [(google.api.field_behavior) = OPTIONAL];\n", wrapperType, SanitizeName(column.Name), fieldNumber)
				}
			} else {
				fmt.Fprintf(sb, "  %s %s = %d;\n", wrapperType, SanitizeName(column.Name), fieldNumber)
			}
			fieldNumber++
		}
	}
}

// getProjectionInfo returns the projection if the column is a projection primary key, nil otherwise
func (g *Generator) getProjectionInfo(table *clickhouse.Table, columnName string) *clickhouse.Projection {
	for i := range table.Projections {
		proj := &table.Projections[i]
		if len(proj.OrderByKey) > 0 && proj.OrderByKey[0] == columnName {
			return proj
		}
	}
	return nil
}

func (g *Generator) writeField(sb *strings.Builder, field *ProtoField) {
	// Write field comment if available
	if g.config.IncludeComments && field.Comment != "" {
		g.writeComment(sb, field.Comment, "  ")
	}

	// No need for optional modifier when using wrapper types
	fmt.Fprintf(sb, "  %s %s = %d;\n",
		field.Type, field.Name, field.Number)
}

func (g *Generator) writeComment(sb *strings.Builder, comment, indent string) {
	if !g.config.IncludeComments {
		return
	}
	lines := strings.SplitSeq(comment, "\n")
	for line := range lines {
		line = strings.TrimSpace(line)
		if line != "" {
			fmt.Fprintf(sb, "%s// %s\n", indent, line)
		}
	}
}

func (g *Generator) writeFile(filename, content string) error {
	if err := os.WriteFile(filename, []byte(content), 0o600); err != nil {
		return fmt.Errorf("failed to write file %s: %w", filename, err)
	}

	g.log.WithField("file", filename).Info("Generated proto file")
	return nil
}

// getProtoType returns the proto type for a ClickHouse base type
func getProtoType(baseType string) string {
	switch baseType {
	case typeInt8, typeInt16, typeInt32:
		return protoInt32
	case typeInt64:
		return protoInt64
	case typeUInt8, typeUInt16, typeUInt32:
		return protoUInt32
	case typeUInt64:
		return protoUInt64
	default:
		return protoString
	}
}

// getProtoTypeForColumn returns the proto type for a ClickHouse column
func getProtoTypeForColumn(column *clickhouse.Column) string {
	// For arrays, add repeated modifier
	if column.IsArray {
		baseProtoType := getProtoType(column.BaseType)
		return "repeated " + baseProtoType
	}

	// For regular columns, just return the base proto type
	return getProtoType(column.BaseType)
}

// validateConversionConfig validates the bigint-to-string conversion configuration
// and logs warnings for any misconfigured fields
//
//nolint:gocyclo // Validation logic complexity is acceptable
func (g *Generator) validateConversionConfig(tables []*clickhouse.Table) {
	convConfig := &g.config.Conversion

	// Build a map of table → columns for validation
	tableColumns := g.buildTableColumnsMap(tables)

	// Validate table-scoped conversions
	g.validateTableScopedConversions(convConfig, tableColumns)

	// Validate CLI-provided patterns
	g.validateCLIPatterns(convConfig, tableColumns)
}

// buildTableColumnsMap creates a map of table name to column map for validation
func (g *Generator) buildTableColumnsMap(tables []*clickhouse.Table) map[string]map[string]*clickhouse.Column {
	tableColumns := make(map[string]map[string]*clickhouse.Column, len(tables))
	for _, table := range tables {
		colMap := make(map[string]*clickhouse.Column, len(table.Columns))
		for i := range table.Columns {
			colMap[table.Columns[i].Name] = &table.Columns[i]
		}
		tableColumns[table.Name] = colMap
	}
	return tableColumns
}

// validateTableScopedConversions validates table-scoped bigint-to-string conversions
func (g *Generator) validateTableScopedConversions(convConfig *config.ConversionConfig, tableColumns map[string]map[string]*clickhouse.Column) {
	for tableName, fieldNames := range convConfig.BigIntToString {
		colMap, tableExists := tableColumns[tableName]
		if !tableExists {
			g.log.WithField(logFieldTable, tableName).Warn("Table specified in bigint_to_string conversion config not found in tables being generated")
			continue
		}

		g.validateFieldsInTable(tableName, fieldNames, colMap)
	}
}

// validateFieldsInTable validates that fields exist and are Int64/UInt64 type
func (g *Generator) validateFieldsInTable(tableName string, fieldNames []string, colMap map[string]*clickhouse.Column) {
	for _, fieldName := range fieldNames {
		col, exists := colMap[fieldName]
		if !exists {
			g.log.WithFields(logrus.Fields{
				logFieldTable: tableName,
				logFieldField: fieldName,
			}).Warn("Field specified in bigint_to_string conversion config not found in table")
			continue
		}

		if col.BaseType != typeUInt64 && col.BaseType != typeInt64 {
			g.log.WithFields(logrus.Fields{
				logFieldTable: tableName,
				logFieldField: fieldName,
				"type":        col.BaseType,
				"expected":    "Int64 or UInt64",
			}).Warn("Field marked for bigint-to-string conversion is not Int64/UInt64 type")
		}
	}
}

// validateCLIPatterns validates CLI-provided wildcard patterns
func (g *Generator) validateCLIPatterns(convConfig *config.ConversionConfig, tableColumns map[string]map[string]*clickhouse.Column) {
	for _, pattern := range convConfig.BigIntToStringFields {
		parts := strings.Split(pattern, ".")
		if len(parts) != 2 {
			continue
		}

		g.validatePattern(pattern, parts[0], parts[1], tableColumns)
	}
}

// validatePattern validates a single CLI pattern
func (g *Generator) validatePattern(pattern, tablePattern, fieldPattern string, tableColumns map[string]map[string]*clickhouse.Column) {
	found := false

	for tableName, colMap := range tableColumns {
		// Check if table matches pattern
		if !g.tableMatchesPattern(tablePattern, tableName) {
			continue
		}

		if col, exists := colMap[fieldPattern]; exists {
			found = true
			if col.BaseType != typeUInt64 && col.BaseType != typeInt64 {
				g.log.WithFields(logrus.Fields{
					logFieldTable: tableName,
					logFieldField: fieldPattern,
					"pattern":     pattern,
					"type":        col.BaseType,
					"expected":    "Int64 or UInt64",
				}).Warn("Field matching bigint-to-string pattern is not Int64/UInt64 type")
			}
		}
	}

	if !found && tablePattern != "*" {
		g.log.WithField("pattern", pattern).Warn("Pattern specified in bigint-to-string conversion not found in any table")
	}
}

// tableMatchesPattern checks if a table name matches a pattern
func (g *Generator) tableMatchesPattern(pattern, tableName string) bool {
	return pattern == "*" || pattern == tableName
}
