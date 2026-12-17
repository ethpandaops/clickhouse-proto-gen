package protogen

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/ethpandaops/clickhouse-proto-gen/internal/clickhouse"
)

// Companion numbers never reuse existing ordinal+10 message fields or sequential
// request fields. Fail generation on collisions instead of changing a wire type.
const nullFieldOffset uint64 = 100000
const nanoFieldOffset uint64 = 200000
const filterInt64 = "Int64Filter"
const filterNullableInt64 = "NullableInt64Filter"

var errFidelityCollision = errors.New("fidelity companion collision")

func hasNanoCompanion(col *clickhouse.Column) bool {
	if col == nil || col.IsArray || col.BaseType != clickhouseDateTime64 {
		return false
	}
	_, precisionText, found := strings.Cut(col.Type, "DateTime64(")
	if !found {
		return false
	}
	precisionText = strings.SplitN(precisionText, ",", 2)[0]
	precisionText = strings.SplitN(precisionText, ")", 2)[0]
	precision, err := strconv.Atoi(strings.TrimSpace(precisionText))
	return err == nil && precision > 6 && precision <= 9
}
func nanoFieldNumber(col *clickhouse.Column) uint64 { return nanoFieldOffset + col.Position }
func validateFidelityFields(table *clickhouse.Table) error {
	names := map[string]bool{}
	for _, col := range table.Columns {
		names[SanitizeName(col.Name)] = true
	}
	for _, col := range table.Columns {
		if col.Position+10 >= nullFieldOffset {
			return fmt.Errorf("%w: table %s column ordinal collides with fidelity field range", errFidelityCollision, table.Name)
		}
		suffixes := []string{}
		if hasNullableArrayElements(&col) {
			suffixes = append(suffixes, "_nulls")
		}
		if hasNanoCompanion(&col) {
			suffixes = append(suffixes, "_unix_nano")
		}
		for _, suffix := range suffixes {
			name := SanitizeName(col.Name) + suffix
			if names[name] {
				return fmt.Errorf("%w: table %s companion %s collides with a column", errFidelityCollision, table.Name, name)
			}
			names[name] = true
		}
	}
	return nil
}
func writeFidelityMessageFields(sb *strings.Builder, table *clickhouse.Table) {
	for _, col := range table.Columns {
		name := SanitizeName(col.Name)
		if hasNullableArrayElements(&col) {
			fmt.Fprintf(sb, "  // Element-aligned NULL bitmap for %s: true means NULL, not a measured zero.\n", name)
			fmt.Fprintf(sb, "  // Require equal lengths; an absent bitmap from an older producer means nullability is unknown.\n  repeated bool %s_nulls = %d;\n", name, nullFieldOffset+col.Position)
		}
		if hasNanoCompanion(&col) {
			typ := "optional int64"
			if col.IsNullable {
				typ = wrapperInt64
			}
			fmt.Fprintf(sb, "  // Exact signed Unix nanoseconds; %s retains its legacy microsecond units.\n  %s %s_unix_nano = %d;\n", name, typ, name, nanoFieldNumber(&col))
		}
	}
}
func (g *Generator) writeFidelityRequestFields(sb *strings.Builder, table *clickhouse.Table) {
	for _, col := range table.Columns {
		if !hasNanoCompanion(&col) {
			continue
		}
		typ := filterInt64
		if col.IsNullable {
			typ = filterNullableInt64
		}
		annotation := ""
		if g.shouldGenerateAPI(table.Name) {
			annotation = " [(google.api.field_behavior) = OPTIONAL]"
			primary := len(table.SortingKey) > 0 && table.SortingKey[0] == col.Name
			for _, projection := range table.Projections {
				if len(projection.OrderByKey) > 0 && projection.OrderByKey[0] == col.Name {
					primary = true
				}
			}
			if primary {
				annotation = " [(google.api.field_behavior) = OPTIONAL, (clickhouse.v1.required_group) = \"primary_key\"]"
			}
		}
		fmt.Fprintf(sb, "\n  // Exact signed Unix nanosecond filter for %s. Do not combine with its legacy microsecond filter.\n  %s %s_unix_nano = %d%s;\n", col.Name, typ, SanitizeName(col.Name), nanoFieldNumber(&col), annotation)
	}
}
func fidelitySelectExpressions(col *clickhouse.Column, table *clickhouse.Table) []string {
	expressions := []string{}
	src := "`_t`.`" + col.Name + "`"
	if col.DefaultKind == defaultKindAlias {
		src = aliasExpression(col, table)
	}
	if hasNullableArrayElements(col) {
		expressions = append(expressions, fmt.Sprintf("arrayMap(x -> isNull(x), %s) AS `%s_nulls`", src, SanitizeName(col.Name)))
	}
	if hasNanoCompanion(col) {
		expressions = append(expressions, fmt.Sprintf("toUnixTimestamp64Nano(%s) AS `%s_unix_nano`", src, SanitizeName(col.Name)))
	}
	return expressions
}
func fidelityRowFields(col *clickhouse.Column) []*rowField {
	fields := []*rowField{}
	if hasNullableArrayElements(col) {
		name := SanitizeName(col.Name) + "_nulls"
		field := goCamelCase(name)
		fields = append(fields, &rowField{goName: field, goType: "[]uint8", column: name, jsonName: name, convLines: []string{
			fmt.Sprintf("\tp.%s = make([]bool, len(r.%s))", field, field),
			fmt.Sprintf("\tfor i, value := range r.%s { p.%s[i] = value != 0 }", field, field),
		}})
	}
	if hasNanoCompanion(col) {
		name := SanitizeName(col.Name) + "_unix_nano"
		field := goCamelCase(name)
		f := &rowField{goName: field, goType: protoInt64, column: name, jsonName: name, convLines: []string{fmt.Sprintf("\t{ value := r.%s; p.%s = &value }", field, field)}}
		if col.IsNullable {
			f.goType = "*int64"
			f.imports = []string{wrapperspbImport}
			f.convLines = []string{fmt.Sprintf("\tif r.%s != nil { p.%s = wrapperspb.Int64(*r.%s) }", field, field, field)}
		}
		fields = append(fields, f)
	}
	return fields
}
func (g *Generator) writeNanoFilters(sb *strings.Builder, table *clickhouse.Table) {
	for _, col := range table.Columns {
		if !hasNanoCompanion(&col) {
			continue
		}
		field := goCamelCase(SanitizeName(col.Name))
		column, tableColumn := col.Name, "_t."+col.Name
		if col.DefaultKind == defaultKindAlias {
			column = aliasExpression(&col, table)
			tableColumn = column
		}
		typ := filterInt64
		if col.IsNullable {
			typ = filterNullableInt64
		}
		fmt.Fprintf(sb, "\tif req.%sUnixNano != nil {\n", field)
		fmt.Fprintf(sb, "\t\tif req.%s != nil { return SQLQuery{}, fmt.Errorf(%q) }\n", field, "use either "+col.Name+" or "+col.Name+"_unix_nano, not both")
		fmt.Fprintf(sb, "\t\tswitch filter := req.%sUnixNano.Filter.(type) {\n", field)
		for _, op := range []struct{ name, sql string }{{"Eq", "="}, {"Ne", "!="}, {"Lt", "<"}, {"Lte", "<="}, {"Gt", ">"}, {"Gte", ">="}} {
			fmt.Fprintf(sb, "\t\tcase *%s_%s:\n\t\t\tqb.AddCondition(%q, %q, DateTime64NanoValue{filter.%s})\n", typ, op.name, column, op.sql, op.name)
		}
		fmt.Fprintf(sb, "\t\tcase *%s_Between:\n", typ)
		fmt.Fprintf(sb, "\t\t\tif filter.Between == nil { return SQLQuery{}, fmt.Errorf(\"missing nanosecond range\") }\n")
		fmt.Fprintf(sb, "\t\t\tmax := filter.Between.Min\n\t\t\tif filter.Between.Max != nil { max = filter.Between.Max.Value }\n")
		fmt.Fprintf(sb, "\t\t\tqb.AddBetweenCondition(%q, DateTime64NanoValue{filter.Between.Min}, DateTime64NanoValue{max})\n", column)
		for _, op := range []string{"In", "NotIn"} {
			fmt.Fprintf(sb, "\t\tcase *%s_%s:\n\t\t\tif filter.%s != nil {\n", typ, op, op)
			fmt.Fprintf(sb, "\t\t\t\tvalues := make([]interface{}, len(filter.%s.Values))\n\t\t\t\tfor i,v := range filter.%s.Values { values[i] = DateTime64NanoValue{v} }\n", op, op)
			fmt.Fprintf(sb, "\t\t\t\tqb.Add%sCondition(%q, values)\n\t\t\t}\n", op, column)
		}
		if col.IsNullable {
			fmt.Fprintf(sb, "\t\tcase *%s_IsNull:\n\t\t\tqb.AddIsNullCondition(%q)\n", typ, tableColumn)
			fmt.Fprintf(sb, "\t\tcase *%s_IsNotNull:\n\t\t\tqb.AddIsNotNullCondition(%q)\n", typ, tableColumn)
		}
		fmt.Fprintf(sb, "\t\tdefault:\n\t\t\treturn SQLQuery{}, fmt.Errorf(\"empty nanosecond filter\")\n\t\t}\n\t}\n")
	}
}
