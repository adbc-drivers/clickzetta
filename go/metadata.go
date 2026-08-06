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
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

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

	reader, err := queryArrowStream(ctx, c.conn, "SHOW SCHEMAS", nil)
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

func (c *connectionImpl) GetTablesForDBSchema(ctx context.Context, catalog string, schema string, tableFilter *string, columnFilter *string, includeColumns bool) ([]driverbase.TableInfo, error) {
	if c.conn == nil {
		return nil, adbc.Error{Code: adbc.StatusInvalidState, Msg: "connection is nil"}
	}
	if catalog != c.conn.GetCatalog() {
		return []driverbase.TableInfo{}, nil
	}

	reader, err := queryArrowStream(ctx, c.conn, "SHOW TABLES IN "+quoteIdentifier(schema), nil)
	if err != nil {
		return nil, metadataError("list tables", err)
	}

	tables, err := readTables(reader, tableFilter)
	reader.Release()
	if err != nil {
		return nil, err
	}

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

func (c *connectionImpl) getColumns(ctx context.Context, schema string, table string, columnFilter *string) ([]driverbase.ColumnInfo, error) {
	query := "DESC TABLE " + quoteIdentifier(schema) + "." + quoteIdentifier(table)
	reader, err := queryArrowStream(ctx, c.conn, query, nil)
	if err != nil {
		return nil, metadataError("describe table", err)
	}
	defer reader.Release()

	columns := make([]driverbase.ColumnInfo, 0)
	seen := make(map[string]struct{})
	var ordinal int32
	for reader.Next() {
		record := reader.RecordBatch()
		names, err := stringColumn(record, "column_name")
		if err != nil {
			return nil, err
		}
		types, err := stringColumn(record, "data_type")
		if err != nil {
			return nil, err
		}
		comments, _ := optionalStringColumn(record, "comment")

		for row := 0; row < names.Len(); row++ {
			if names.IsNull(row) {
				continue
			}
			ordinal++
			name := names.Value(row)
			if columnFilter != nil && !matchesSearchPattern(name, *columnFilter) {
				continue
			}
			if _, exists := seen[name]; exists {
				continue
			}
			seen[name] = struct{}{}

			position := ordinal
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
	}
	if err := reader.Err(); err != nil {
		return nil, metadataError("read table columns", err)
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
		views, _ := optionalBooleanColumn(record, "is_view")
		materialized, _ := optionalBooleanColumn(record, "is_materialized_view")
		external, _ := optionalBooleanColumn(record, "is_external")
		dynamic, _ := optionalBooleanColumn(record, "is_dynamic")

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
