// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clickzetta

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

func (c *connectionImpl) GetObjects(ctx context.Context, depth adbc.ObjectDepth, catalogFilter *string, schemaFilter *string, tableFilter *string, columnFilter *string, tableTypes []string) (array.RecordReader, error) {
	catalogs, err := c.GetCatalogs(ctx, catalogFilter)
	if err != nil {
		return nil, err
	}

	tableTypeFilter := newTableTypeFilter(tableTypes)
	objects := make([]driverbase.GetObjectsInfo, 0, len(catalogs))
	for _, catalog := range catalogs {
		object := driverbase.GetObjectsInfo{CatalogName: driverbase.Nullable(catalog)}
		if depth != adbc.ObjectDepthCatalogs {
			schemas, err := c.GetDBSchemasForCatalog(ctx, catalog, schemaFilter)
			if err != nil {
				return nil, err
			}
			object.CatalogDbSchemas = make([]driverbase.DBSchemaInfo, 0, len(schemas))
			for _, schema := range schemas {
				schemaInfo := driverbase.DBSchemaInfo{DbSchemaName: driverbase.Nullable(schema)}
				if depth != adbc.ObjectDepthDBSchemas {
					includeColumns := depth == adbc.ObjectDepthColumns
					tables, err := c.GetTablesForDBSchema(ctx, catalog, schema, tableFilter, columnFilter, tableTypeFilter, includeColumns)
					if err != nil {
						return nil, err
					}
					schemaInfo.DbSchemaTables = tables
				}
				object.CatalogDbSchemas = append(object.CatalogDbSchemas, schemaInfo)
			}
		}
		objects = append(objects, object)
	}

	objectCh := make(chan driverbase.GetObjectsInfo, len(objects))
	for _, object := range objects {
		objectCh <- object
	}
	close(objectCh)
	errCh := make(chan error)
	close(errCh)
	return driverbase.BuildGetObjectsRecordReader(c.Alloc, objectCh, errCh)
}

func (c *connectionImpl) GetCatalogs(_ context.Context, catalogFilter *string) ([]string, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}

	catalog := c.conn.GetCatalog()
	if catalogFilter != nil && !matchesSearchPattern(catalog, *catalogFilter) {
		return []string{}, nil
	}
	return []string{catalog}, nil
}

func (c *connectionImpl) GetDBSchemasForCatalog(ctx context.Context, catalog string, schemaFilter *string) ([]string, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	if catalog != c.conn.GetCatalog() {
		return []string{}, nil
	}

	reader, err := queryArrowStreamRetryDuplicate(ctx, c.conn, "SHOW SCHEMAS", nil)
	if err != nil {
		return nil, metadataError("list schemas", err)
	}
	defer reader.Release()

	var schemas []string
	for reader.Next() {
		record := reader.RecordBatch()
		column, err := stringColumn(record, "schema_name")
		if err != nil {
			return nil, err
		}
		for row := 0; row < column.Len(); row++ {
			if column.IsNull(row) {
				continue
			}
			schema := column.Value(row)
			if schemaFilter == nil || matchesSearchPattern(schema, *schemaFilter) {
				schemas = append(schemas, schema)
			}
		}
	}
	if err := reader.Err(); err != nil {
		return nil, metadataError("read schemas", err)
	}

	sort.Strings(schemas)
	return schemas, nil
}

func (c *connectionImpl) GetTablesForDBSchema(ctx context.Context, catalog string, schema string, tableFilter *string, columnFilter *string, tableTypeFilter map[string]struct{}, includeColumns bool) ([]driverbase.TableInfo, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	if catalog != c.conn.GetCatalog() {
		return []driverbase.TableInfo{}, nil
	}

	reader, err := queryArrowStreamRetryDuplicate(ctx, c.conn, "SHOW TABLES IN "+quoteIdentifier(schema), nil)
	if err != nil {
		return nil, metadataError("list tables", err)
	}

	tables, err := readTables(reader, tableFilter)
	reader.Release()
	if err != nil {
		return nil, err
	}
	// Filter by type before describing columns so excluded tables never cost a
	// DESC TABLE round trip.
	tables = filterTablesByType(tables, tableTypeFilter)
	if includeColumns {
		for index := range tables {
			columns, err := c.getColumns(ctx, schema, tables[index].TableName, columnFilter)
			if err != nil {
				return nil, err
			}
			tables[index].TableColumns = columns
		}
	}

	sort.Slice(tables, func(left, right int) bool {
		return tables[left].TableName < tables[right].TableName
	})
	return tables, nil
}

func newTableTypeFilter(tableTypes []string) map[string]struct{} {
	if len(tableTypes) == 0 {
		return nil
	}
	filter := make(map[string]struct{}, len(tableTypes))
	for _, tableType := range tableTypes {
		filter[strings.ToUpper(tableType)] = struct{}{}
	}
	return filter
}

func filterTablesByType(tables []driverbase.TableInfo, filter map[string]struct{}) []driverbase.TableInfo {
	if filter == nil {
		return tables
	}
	filtered := make([]driverbase.TableInfo, 0, len(tables))
	for _, table := range tables {
		if _, ok := filter[strings.ToUpper(table.TableType)]; ok {
			filtered = append(filtered, table)
		}
	}
	return filtered
}

// GetTableSchema implements the adbc.Connection method of the same name. The
// Arrow types it returns mirror what SELECT * yields for the table, so callers
// can preallocate for a query without running one.
func (c *connectionImpl) GetTableSchema(ctx context.Context, catalog *string, dbSchema *string, tableName string) (*arrow.Schema, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	if catalog != nil && *catalog != "" && *catalog != c.conn.GetCatalog() {
		return nil, adbc.Error{Code: adbc.StatusNotFound, Msg: "catalog not found: " + *catalog}
	}
	if tableName == "" {
		return nil, adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "table name is required"}
	}
	schema := c.conn.GetSchema()
	if dbSchema != nil && *dbSchema != "" {
		schema = *dbSchema
	}

	columns, err := c.getColumns(ctx, schema, tableName, nil)
	if err != nil {
		return nil, err
	}
	fields := make([]arrow.Field, 0, len(columns))
	for _, column := range columns {
		typeName := ""
		if column.XdbcTypeName != nil {
			typeName = *column.XdbcTypeName
		}
		dataType, nullable, err := arrowTypeFromClickZetta(column.ColumnName, typeName)
		if err != nil {
			return nil, err
		}
		field := arrow.Field{Name: column.ColumnName, Type: dataType, Nullable: nullable}
		fields = append(fields, field)
	}
	return arrow.NewSchema(fields, nil), nil
}

// arrowTypeFromClickZetta maps a DESC TABLE type string such as "decimal(10,2)"
// or "bigint not null" to the Arrow type SELECT * yields for that column.
func arrowTypeFromClickZetta(column, typeName string) (arrow.DataType, bool, error) {
	text := strings.ToLower(strings.TrimSpace(typeName))
	if text == "" {
		return nil, false, adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("column %q has no type reported by DESC TABLE", column)}
	}
	nullable := true
	if rest, ok := strings.CutSuffix(text, " not null"); ok {
		nullable = false
		text = strings.TrimSpace(rest)
	}
	dataType, err := parseClickZettaType(text)
	if err != nil {
		return nil, false, adbc.Error{Code: adbc.StatusNotImplemented, Msg: fmt.Sprintf("column %q: %v", column, err)}
	}
	return dataType, nullable, nil
}

// parseClickZettaType parses the lowercased type text DESC TABLE reports,
// including the angle-bracket forms for nested types. Unknown names fall back
// to STRING, matching how clickZettaType treats unsupported types on ingest.
func parseClickZettaType(text string) (arrow.DataType, error) {
	text = strings.TrimSpace(text)
	base := text
	arguments := ""
	if index := strings.IndexAny(text, "(<"); index >= 0 {
		base = strings.TrimSpace(text[:index])
		opening := text[index]
		closing := byte(')')
		if opening == '<' {
			closing = '>'
		}
		if text[len(text)-1] != closing {
			return nil, fmt.Errorf("malformed type %q", text)
		}
		arguments = text[index+1 : len(text)-1]
	}

	switch base {
	case "boolean", "bool":
		return arrow.FixedWidthTypes.Boolean, nil
	case "tinyint":
		return arrow.PrimitiveTypes.Int8, nil
	case "smallint":
		return arrow.PrimitiveTypes.Int16, nil
	case "int", "integer":
		return arrow.PrimitiveTypes.Int32, nil
	case "bigint":
		return arrow.PrimitiveTypes.Int64, nil
	case "float":
		return arrow.PrimitiveTypes.Float32, nil
	case "double":
		return arrow.PrimitiveTypes.Float64, nil
	case "string", "varchar", "char", "text":
		return arrow.BinaryTypes.String, nil
	case "binary", "varbinary":
		return arrow.BinaryTypes.Binary, nil
	case "date":
		return arrow.FixedWidthTypes.Date32, nil
	case "timestamp_ntz":
		// SELECT returns these without a timezone.
		return &arrow.TimestampType{Unit: arrow.Microsecond}, nil
	case "timestamp", "timestamp_ltz", "timestamptz":
		// SELECT normalizes zoned timestamps to UTC microseconds.
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, nil
	case "decimal":
		parts := strings.Split(arguments, ",")
		if len(parts) != 2 {
			return nil, fmt.Errorf("malformed decimal type %q", text)
		}
		precision, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil {
			return nil, fmt.Errorf("malformed decimal precision in %q", text)
		}
		scale, err := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil {
			return nil, fmt.Errorf("malformed decimal scale in %q", text)
		}
		return &arrow.Decimal128Type{Precision: int32(precision), Scale: int32(scale)}, nil
	case "array":
		element, err := parseClickZettaType(arguments)
		if err != nil {
			return nil, err
		}
		return arrow.ListOf(element), nil
	case "map":
		parts := splitTypeArguments(arguments)
		if len(parts) != 2 {
			return nil, fmt.Errorf("malformed map type %q", text)
		}
		key, err := parseClickZettaType(parts[0])
		if err != nil {
			return nil, err
		}
		value, err := parseClickZettaType(parts[1])
		if err != nil {
			return nil, err
		}
		return arrow.MapOf(key, value), nil
	case "struct":
		parts := splitTypeArguments(arguments)
		fields := make([]arrow.Field, 0, len(parts))
		for _, part := range parts {
			name, fieldType, found := strings.Cut(part, ":")
			if !found {
				return nil, fmt.Errorf("malformed struct field %q in %q", part, text)
			}
			dataType, err := parseClickZettaType(fieldType)
			if err != nil {
				return nil, err
			}
			fields = append(fields, arrow.Field{Name: strings.TrimSpace(name), Type: dataType, Nullable: true})
		}
		return arrow.StructOf(fields...), nil
	default:
		return arrow.BinaryTypes.String, nil
	}
}

// splitTypeArguments splits a type argument list on commas that are not nested
// inside parentheses or angle brackets, so "map<string,int>,int" is two parts.
func splitTypeArguments(arguments string) []string {
	var parts []string
	depth := 0
	start := 0
	for index := 0; index < len(arguments); index++ {
		switch arguments[index] {
		case '(', '<':
			depth++
		case ')', '>':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(arguments[start:index]))
				start = index + 1
			}
		}
	}
	parts = append(parts, strings.TrimSpace(arguments[start:]))
	return parts
}

func (c *connectionImpl) getColumns(ctx context.Context, schema string, table string, columnFilter *string) ([]driverbase.ColumnInfo, error) {
	query := "DESC TABLE " + quoteIdentifier(schema) + "." + quoteIdentifier(table)
	reader, err := queryArrowStreamRetryDuplicate(ctx, c.conn, query, nil)
	if err != nil {
		if isMissingTableError(err) {
			return nil, adbc.Error{Code: adbc.StatusNotFound, Msg: fmt.Sprintf("table not found: %s.%s", schema, table)}
		}
		return nil, metadataError("describe table", err)
	}
	defer reader.Release()

	columns := make([]driverbase.ColumnInfo, 0)
	seen := make(map[string]struct{})
	var ordinal int32
	for reader.Next() {
		columns, err = appendDescribedColumns(columns, reader.RecordBatch(), seen, &ordinal, columnFilter)
		if err != nil {
			return nil, err
		}
	}
	if err := reader.Err(); err != nil {
		return nil, metadataError("read table columns", err)
	}
	return columns, nil
}

// appendDescribedColumns folds one DESC TABLE batch into columns. seen and
// ordinal carry across batches so a table's ordinals stay 1-based over the
// whole result rather than restarting per batch.
func appendDescribedColumns(columns []driverbase.ColumnInfo, record arrow.RecordBatch, seen map[string]struct{}, ordinal *int32, columnFilter *string) ([]driverbase.ColumnInfo, error) {
	names, err := stringColumn(record, "column_name")
	if err != nil {
		return nil, err
	}
	types, err := stringColumn(record, "data_type")
	if err != nil {
		return nil, err
	}
	// comment is display-only, so an unexpected type (e.g. an all-null column
	// typed as Null) drops the remarks instead of failing the whole describe.
	comments, _ := optionalStringColumn(record, "comment")

	for row := 0; row < names.Len(); row++ {
		if names.IsNull(row) {
			continue
		}
		name := names.Value(row)
		// A repeated DESC row describes a column already seen rather than a new
		// one, so it must not consume an ordinal. A filtered-out column does
		// still occupy its position in the table, so the counter advances before
		// the filter is applied.
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		(*ordinal)++
		if columnFilter != nil && !matchesSearchPattern(name, *columnFilter) {
			continue
		}

		position := *ordinal
		column := driverbase.ColumnInfo{ColumnName: name, OrdinalPosition: &position}
		if !types.IsNull(row) {
			typeName := types.Value(row)
			column.XdbcTypeName = &typeName
		}
		if comments != nil && !comments.IsNull(row) && comments.Value(row) != "" {
			comment := comments.Value(row)
			column.Remarks = &comment
		}
		columns = append(columns, column)
	}
	return columns, nil
}

func readTables(reader array.RecordReader, tableFilter *string) ([]driverbase.TableInfo, error) {
	tables := make([]driverbase.TableInfo, 0)
	seen := make(map[string]struct{})
	for reader.Next() {
		record := reader.RecordBatch()
		names, err := stringColumn(record, "table_name")
		if err != nil {
			return nil, err
		}
		views, err := optionalBooleanColumn(record, "is_view")
		if err != nil {
			return nil, err
		}
		materialized, err := optionalBooleanColumn(record, "is_materialized_view")
		if err != nil {
			return nil, err
		}
		external, err := optionalBooleanColumn(record, "is_external")
		if err != nil {
			return nil, err
		}
		dynamic, err := optionalBooleanColumn(record, "is_dynamic")
		if err != nil {
			return nil, err
		}

		for row := 0; row < names.Len(); row++ {
			if names.IsNull(row) {
				continue
			}
			name := names.Value(row)
			if tableFilter != nil && !matchesSearchPattern(name, *tableFilter) {
				continue
			}
			if _, exists := seen[name]; exists {
				continue
			}
			seen[name] = struct{}{}
			tables = append(tables, driverbase.TableInfo{
				TableName:        name,
				TableType:        metadataTableType(row, views, materialized, external, dynamic),
				TableColumns:     []driverbase.ColumnInfo{},
				TableConstraints: []driverbase.ConstraintInfo{},
			})
		}
	}
	if err := reader.Err(); err != nil {
		return nil, metadataError("read tables", err)
	}
	return tables, nil
}

func metadataTableType(row int, views, materialized, external, dynamic *array.Boolean) string {
	switch {
	case booleanValue(materialized, row):
		return "MATERIALIZED VIEW"
	case booleanValue(dynamic, row):
		return "DYNAMIC TABLE"
	case booleanValue(external, row):
		return "EXTERNAL TABLE"
	case booleanValue(views, row):
		return "VIEW"
	default:
		return "TABLE"
	}
}

func booleanValue(column *array.Boolean, row int) bool {
	return column != nil && row < column.Len() && !column.IsNull(row) && column.Value(row)
}

func stringColumn(record arrow.RecordBatch, name string) (*array.String, error) {
	column, err := optionalStringColumn(record, name)
	if err != nil {
		return nil, err
	}
	if column == nil {
		return nil, metadataError("read metadata", fmt.Errorf("missing column %q", name))
	}
	return column, nil
}

func optionalStringColumn(record arrow.RecordBatch, name string) (*array.String, error) {
	indices := record.Schema().FieldIndices(name)
	if len(indices) == 0 {
		return nil, nil
	}
	column, ok := record.Column(indices[0]).(*array.String)
	if !ok {
		return nil, metadataError("read metadata", fmt.Errorf("column %q has type %s", name, record.Column(indices[0]).DataType()))
	}
	return column, nil
}

func optionalBooleanColumn(record arrow.RecordBatch, name string) (*array.Boolean, error) {
	indices := record.Schema().FieldIndices(name)
	if len(indices) == 0 {
		return nil, nil
	}
	column, ok := record.Column(indices[0]).(*array.Boolean)
	if !ok {
		return nil, metadataError("read metadata", fmt.Errorf("column %q has type %s", name, record.Column(indices[0]).DataType()))
	}
	return column, nil
}

func quoteIdentifier(identifier string) string {
	return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
}

func matchesSearchPattern(value string, pattern string) bool {
	var expression strings.Builder
	expression.WriteString("(?s)^")
	escaped := false
	for _, character := range pattern {
		if escaped {
			expression.WriteString(regexp.QuoteMeta(string(character)))
			escaped = false
			continue
		}
		switch character {
		case '\\':
			escaped = true
		case '%':
			expression.WriteString(".*")
		case '_':
			expression.WriteString(".")
		default:
			expression.WriteString(regexp.QuoteMeta(string(character)))
		}
	}
	if escaped {
		expression.WriteString(regexp.QuoteMeta("\\"))
	}
	expression.WriteString("$")
	return regexp.MustCompile(expression.String()).MatchString(value)
}

func metadataError(operation string, err error) error {
	return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to %s: %v", operation, err)}
}
