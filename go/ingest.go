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
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

func (s *statementImpl) executeIngest(ctx context.Context) (int64, error) {
	if s.bound == nil && s.boundStream == nil {
		return -1, adbc.Error{Code: adbc.StatusInvalidState, Msg: "must bind data before bulk ingestion"}
	}
	if s.ingestOptions.Temporary {
		return -1, adbc.Error{Code: adbc.StatusNotImplemented, Msg: "temporary table ingestion is not supported"}
	}

	schema := s.bindingSchema()
	if schema == nil {
		return -1, adbc.Error{Code: adbc.StatusInvalidState, Msg: "bound data has no schema"}
	}
	table := qualifiedTableName(s.ingestOptions.CatalogName, s.ingestOptions.SchemaName, s.ingestOptions.TableName)

	switch s.ingestOptions.Mode {
	case adbc.OptionValueIngestModeAppend:
	case adbc.OptionValueIngestModeCreate:
		if err := s.executeDDL(ctx, createTableSQL(table, schema, false)); err != nil {
			return -1, err
		}
	case adbc.OptionValueIngestModeCreateAppend:
		if err := s.executeDDL(ctx, createTableSQL(table, schema, true)); err != nil {
			return -1, err
		}
	case adbc.OptionValueIngestModeReplace:
		if err := s.executeDDL(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
			return -1, err
		}
		if err := s.executeDDL(ctx, createTableSQL(table, schema, false)); err != nil {
			return -1, err
		}
	default:
		return -1, adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "unsupported ingestion mode: " + s.ingestOptions.Mode}
	}

	if s.bound != nil {
		if err := s.insertRecord(ctx, table, s.bound); err != nil {
			return -1, err
		}
		return -1, nil
	}

	for s.boundStream.Next() {
		if err := s.insertRecord(ctx, table, s.boundStream.RecordBatch()); err != nil {
			return -1, err
		}
	}
	if err := s.boundStream.Err(); err != nil {
		return -1, adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to read bound stream: %v", err)}
	}
	return -1, nil
}

func (s *statementImpl) bindingSchema() *arrow.Schema {
	if s.bound != nil {
		return s.bound.Schema()
	}
	if s.boundStream != nil {
		return s.boundStream.Schema()
	}
	return nil
}

func (s *statementImpl) executeDDL(ctx context.Context, query string) error {
	reader, err := queryArrowStream(ctx, s.conn.conn, query, nil)
	if err != nil {
		return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to execute ingestion DDL: %v", err)}
	}
	reader.Release()
	return nil
}

func (s *statementImpl) insertRecord(ctx context.Context, table string, record arrow.RecordBatch) error {
	if record.NumRows() == 0 {
		return nil
	}

	var query strings.Builder
	query.WriteString("INSERT INTO ")
	query.WriteString(table)
	query.WriteString(" (")
	for index, field := range record.Schema().Fields() {
		if index > 0 {
			query.WriteString(", ")
		}
		query.WriteString(quoteIdentifier(field.Name))
	}
	query.WriteString(") VALUES ")

	for row := 0; row < int(record.NumRows()); row++ {
		if row > 0 {
			query.WriteString(", ")
		}
		query.WriteByte('(')
		for column := 0; column < int(record.NumCols()); column++ {
			if column > 0 {
				query.WriteString(", ")
			}
			literal, err := arrowValueSQL(record.Column(column), row)
			if err != nil {
				return adbc.Error{Code: adbc.StatusNotImplemented, Msg: fmt.Sprintf("cannot ingest column %q: %v", record.Schema().Field(column).Name, err)}
			}
			query.WriteString(literal)
		}
		query.WriteByte(')')
	}

	reader, err := queryArrowStream(ctx, s.conn.conn, query.String(), nil)
	if err != nil {
		return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to insert bound data: %v", err)}
	}
	reader.Release()
	return nil
}

func createTableSQL(table string, schema *arrow.Schema, ifNotExists bool) string {
	var query strings.Builder
	query.WriteString("CREATE TABLE ")
	if ifNotExists {
		query.WriteString("IF NOT EXISTS ")
	}
	query.WriteString(table)
	query.WriteString(" (")
	for index, field := range schema.Fields() {
		if index > 0 {
			query.WriteString(", ")
		}
		query.WriteString(quoteIdentifier(field.Name))
		query.WriteByte(' ')
		query.WriteString(clickZettaType(field.Type))
		if !field.Nullable {
			query.WriteString(" NOT NULL")
		}
	}
	query.WriteByte(')')
	return query.String()
}

func clickZettaType(dataType arrow.DataType) string {
	switch dataType.ID() {
	case arrow.BOOL:
		return "BOOLEAN"
	case arrow.INT8:
		return "TINYINT"
	case arrow.INT16:
		return "SMALLINT"
	case arrow.INT32, arrow.UINT8, arrow.UINT16:
		return "INT"
	case arrow.INT64, arrow.UINT32:
		return "BIGINT"
	case arrow.UINT64:
		return "DECIMAL(20, 0)"
	case arrow.FLOAT16, arrow.FLOAT32:
		return "FLOAT"
	case arrow.FLOAT64:
		return "DOUBLE"
	case arrow.DECIMAL128:
		typeInfo := dataType.(*arrow.Decimal128Type)
		return fmt.Sprintf("DECIMAL(%d, %d)", typeInfo.Precision, typeInfo.Scale)
	case arrow.DECIMAL256:
		typeInfo := dataType.(*arrow.Decimal256Type)
		return fmt.Sprintf("DECIMAL(%d, %d)", typeInfo.Precision, typeInfo.Scale)
	case arrow.DATE32, arrow.DATE64:
		return "DATE"
	case arrow.TIMESTAMP:
		typeInfo := dataType.(*arrow.TimestampType)
		if typeInfo.TimeZone == "" {
			return "TIMESTAMP_NTZ"
		}
		return "TIMESTAMP"
	case arrow.TIME32, arrow.TIME64:
		return "STRING"
	case arrow.BINARY, arrow.LARGE_BINARY, arrow.FIXED_SIZE_BINARY, arrow.BINARY_VIEW:
		return "BINARY"
	case arrow.STRING, arrow.LARGE_STRING, arrow.STRING_VIEW:
		return "STRING"
	default:
		return "STRING"
	}
}

func arrowValueSQL(column arrow.Array, row int) (string, error) {
	if column.IsNull(row) {
		return "NULL", nil
	}

	switch values := column.(type) {
	case *array.Boolean:
		return strconv.FormatBool(values.Value(row)), nil
	case *array.Int8:
		return strconv.FormatInt(int64(values.Value(row)), 10), nil
	case *array.Int16:
		return strconv.FormatInt(int64(values.Value(row)), 10), nil
	case *array.Int32:
		return strconv.FormatInt(int64(values.Value(row)), 10), nil
	case *array.Int64:
		return strconv.FormatInt(values.Value(row), 10), nil
	case *array.Uint8:
		return strconv.FormatUint(uint64(values.Value(row)), 10), nil
	case *array.Uint16:
		return strconv.FormatUint(uint64(values.Value(row)), 10), nil
	case *array.Uint32:
		return strconv.FormatUint(uint64(values.Value(row)), 10), nil
	case *array.Uint64:
		return strconv.FormatUint(values.Value(row), 10), nil
	case *array.Float32:
		return strconv.FormatFloat(float64(values.Value(row)), 'g', -1, 32), nil
	case *array.Float16:
		return strconv.FormatFloat(float64(values.Value(row).Float32()), 'g', -1, 32), nil
	case *array.Float64:
		return strconv.FormatFloat(values.Value(row), 'g', -1, 64), nil
	case *array.String:
		return quoteString(values.Value(row)), nil
	case *array.LargeString:
		return quoteString(values.Value(row)), nil
	case *array.StringView:
		return quoteString(values.Value(row)), nil
	case *array.Binary:
		return "X'" + hex.EncodeToString(values.Value(row)) + "'", nil
	case *array.LargeBinary:
		return "X'" + hex.EncodeToString(values.Value(row)) + "'", nil
	case *array.FixedSizeBinary:
		return "X'" + hex.EncodeToString(values.Value(row)) + "'", nil
	case *array.BinaryView:
		return "X'" + hex.EncodeToString(values.Value(row)) + "'", nil
	case *array.Date32:
		return "DATE '" + values.Value(row).ToTime().Format("2006-01-02") + "'", nil
	case *array.Date64:
		return "DATE '" + values.Value(row).ToTime().Format("2006-01-02") + "'", nil
	case *array.Timestamp:
		typeInfo := values.DataType().(*arrow.TimestampType)
		value := values.Value(row).ToTime(typeInfo.Unit).Format("2006-01-02 15:04:05.999999")
		if typeInfo.TimeZone == "" {
			return "TIMESTAMP_NTZ '" + value + "'", nil
		}
		return "TIMESTAMP '" + value + "'", nil
	case *array.Time32, *array.Time64:
		return quoteString(column.ValueStr(row)), nil
	case *array.Decimal128, *array.Decimal256:
		return column.ValueStr(row), nil
	default:
		return "", fmt.Errorf("unsupported Arrow type %s", column.DataType())
	}
}

func quoteString(value string) string {
	escaped := strings.NewReplacer("\\", "\\\\", "'", "\\'").Replace(value)
	return "'" + escaped + "'"
}

func qualifiedTableName(catalog string, schema string, table string) string {
	parts := make([]string, 0, 3)
	if catalog != "" {
		parts = append(parts, quoteIdentifier(catalog))
	}
	if schema != "" {
		parts = append(parts, quoteIdentifier(schema))
	}
	parts = append(parts, quoteIdentifier(table))
	return strings.Join(parts, ".")
}
