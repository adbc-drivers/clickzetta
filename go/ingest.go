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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

func (s *statementImpl) executeIngest(ctx context.Context) (int64, error) {
	defer s.releaseBinding()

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
	// Checked before any DDL runs so an unmappable column fails outright instead
	// of leaving a created table behind that the insert can never populate.
	if err := checkIngestSchema(schema); err != nil {
		return -1, adbc.Error{Code: adbc.StatusInvalidArgument, Msg: err.Error()}
	}
	table := qualifiedTableName(s.ingestOptions.CatalogName, s.ingestOptions.SchemaName, s.ingestOptions.TableName)

	switch s.ingestOptions.Mode {
	case adbc.OptionValueIngestModeAppend:
		if err := s.checkTargetSchema(ctx, schema); err != nil {
			return -1, err
		}
	case adbc.OptionValueIngestModeCreate:
		if err := s.executeDDL(ctx, createTableSQL(table, schema, false)); err != nil {
			return -1, err
		}
	case adbc.OptionValueIngestModeCreateAppend:
		if err := s.executeDDL(ctx, createTableSQL(table, schema, true)); err != nil {
			return -1, err
		}
		// IF NOT EXISTS leaves an existing table untouched, so its columns may
		// not match the data being appended.
		if err := s.checkTargetSchema(ctx, schema); err != nil {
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
		code := adbc.StatusInternal
		if isAlreadyExistsError(err) {
			code = adbc.StatusAlreadyExists
		}
		return adbc.Error{Code: code, Msg: fmt.Sprintf("failed to execute ingestion DDL: %v", err)}
	}
	reader.Release()
	return nil
}

// isAlreadyExistsError reports whether a CREATE TABLE failed because the
// target already exists (CZLH-42000 "Table or view ... already exists").
func isAlreadyExistsError(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "already exists")
}

// checkTargetSchema rejects appending data whose columns the existing table
// does not have. ADBC reports this as AlreadyExists: the table is there, but
// not in a shape the data can go into.
func (s *statementImpl) checkTargetSchema(ctx context.Context, schema *arrow.Schema) error {
	catalog := s.ingestOptions.CatalogName
	dbSchema := s.ingestOptions.SchemaName
	existing, err := s.conn.GetTableSchema(ctx, &catalog, &dbSchema, s.ingestOptions.TableName)
	if err != nil {
		var adbcErr adbc.Error
		if errors.As(err, &adbcErr) && adbcErr.Code == adbc.StatusNotFound {
			// No table yet: plain append reports the insert failure itself.
			return nil
		}
		return err
	}
	columns := make(map[string]struct{}, existing.NumFields())
	for _, field := range existing.Fields() {
		columns[strings.ToLower(field.Name)] = struct{}{}
	}
	for _, field := range schema.Fields() {
		if _, ok := columns[strings.ToLower(field.Name)]; !ok {
			return adbc.Error{Code: adbc.StatusAlreadyExists, Msg: fmt.Sprintf("table %s exists but has no column %q", s.ingestOptions.TableName, field.Name)}
		}
	}
	return nil
}

func (s *statementImpl) insertRecord(ctx context.Context, table string, record arrow.RecordBatch) error {
	if record.NumRows() == 0 {
		return nil
	}

	var prefix strings.Builder
	prefix.WriteString("INSERT INTO ")
	prefix.WriteString(table)
	prefix.WriteString(" (")
	for index, field := range record.Schema().Fields() {
		if index > 0 {
			prefix.WriteString(", ")
		}
		prefix.WriteString(quoteIdentifier(field.Name))
	}
	prefix.WriteString(") VALUES ")

	// Every value is rendered before anything is sent, so a value that cannot
	// be written fails the batch without inserting part of it.
	rows := make([]string, 0, record.NumRows())
	for row := range int(record.NumRows()) {
		var values strings.Builder
		values.WriteByte('(')
		for column := range int(record.NumCols()) {
			if column > 0 {
				values.WriteString(", ")
			}
			literal, err := arrowValueSQL(record.Column(column), row, s.conn.escapeMode)
			if err != nil {
				return adbc.Error{Code: adbc.StatusNotImplemented, Msg: fmt.Sprintf("cannot ingest column %q: %v", record.Schema().Field(column).Name, err)}
			}
			values.WriteString(literal)
		}
		values.WriteByte(')')
		rows = append(rows, values.String())
	}

	for _, statement := range insertStatements(prefix.String(), rows, maxInsertStatementBytes) {
		reader, err := queryArrowStream(ctx, s.conn.conn, statement, nil)
		if err != nil {
			return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to insert bound data: %v", err)}
		}
		reader.Release()
	}
	return nil
}

// maxInsertStatementBytes caps the SQL text of one ingest INSERT. ClickZetta
// rejects statements larger than 5 MB (query-syntax docs), so a batch is split
// below that, leaving room for the request the SDK wraps the text in.
var maxInsertStatementBytes = 4 << 20

// insertStatements groups rendered VALUES rows into INSERT statements of at
// most limit bytes. A row that alone exceeds limit still gets a statement of
// its own, and the server decides whether it fits.
func insertStatements(prefix string, rows []string, limit int) []string {
	var statements []string
	var current strings.Builder
	for _, row := range rows {
		if current.Len() > 0 && current.Len()+len(", ")+len(row) > limit {
			statements = append(statements, current.String())
			current.Reset()
		}
		if current.Len() == 0 {
			current.WriteString(prefix)
		} else {
			current.WriteString(", ")
		}
		current.WriteString(row)
	}
	if current.Len() > 0 {
		statements = append(statements, current.String())
	}
	return statements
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

// maxDecimalPrecision is the largest DECIMAL precision ClickZetta accepts.
// Arrow's Decimal256 allows up to 76, so wider Arrow types cannot be mapped.
const maxDecimalPrecision = 38

// checkIngestSchema rejects columns the driver cannot map before any DDL runs.
func checkIngestSchema(schema *arrow.Schema) error {
	for _, field := range schema.Fields() {
		if err := checkDecimalPrecision(field.Type); err != nil {
			return fmt.Errorf("column %q: %w", field.Name, err)
		}
		if !supportsIngestType(field.Type) {
			return fmt.Errorf("column %q: unsupported Arrow type %s", field.Name, field.Type)
		}
	}
	return nil
}

// valueType unwraps dictionary encoding: the column stores, and is created
// with, the type of its dictionary values.
func valueType(dataType arrow.DataType) arrow.DataType {
	if dictionary, ok := dataType.(*arrow.DictionaryType); ok {
		return valueType(dictionary.ValueType)
	}
	return dataType
}

func supportsIngestType(dataType arrow.DataType) bool {
	dataType = valueType(dataType)
	switch dataType.ID() {
	case arrow.BOOL,
		arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64,
		arrow.FLOAT16, arrow.FLOAT32, arrow.FLOAT64,
		arrow.STRING, arrow.LARGE_STRING, arrow.STRING_VIEW,
		arrow.BINARY, arrow.LARGE_BINARY, arrow.FIXED_SIZE_BINARY, arrow.BINARY_VIEW,
		arrow.DATE32, arrow.DATE64, arrow.TIMESTAMP, arrow.TIME32, arrow.TIME64,
		arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256:
		return true
	default:
		return false
	}
}

func checkDecimalPrecision(dataType arrow.DataType) error {
	decimalType, ok := valueType(dataType).(arrow.DecimalType)
	if !ok {
		return nil
	}
	if decimalType.GetPrecision() > maxDecimalPrecision {
		return fmt.Errorf("decimal precision %d exceeds ClickZetta maximum %d", decimalType.GetPrecision(), maxDecimalPrecision)
	}
	if decimalType.GetScale() < 0 {
		return fmt.Errorf("decimal scale %d is negative; ClickZetta DECIMAL requires a non-negative scale", decimalType.GetScale())
	}
	return nil
}

func clickZettaType(dataType arrow.DataType) string {
	dataType = valueType(dataType)
	// Covers all four Arrow decimal widths (32/64/128/256) in one rule; a
	// per-width switch silently mistypes the widths it forgets.
	if decimalType, ok := dataType.(arrow.DecimalType); ok {
		return fmt.Sprintf("DECIMAL(%d, %d)", decimalType.GetPrecision(), decimalType.GetScale())
	}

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

func arrowValueSQL(column arrow.Array, row int, mode escapeMode) (string, error) {
	// An all-null bound column arrives as Arrow Null and has no value to read.
	if _, ok := column.(*array.Null); ok {
		return "NULL", nil
	}
	if column.IsNull(row) {
		return "NULL", nil
	}
	// Dictionary encoding is a layout, not a different value type: decode it and
	// bind the underlying value.
	if dictionary, ok := column.(*array.Dictionary); ok {
		return arrowValueSQL(dictionary.Dictionary(), dictionary.GetValueIndex(row), mode)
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
		return finiteFloatSQL(float64(values.Value(row)), 32)
	case *array.Float16:
		return finiteFloatSQL(float64(values.Value(row).Float32()), 32)
	case *array.Float64:
		return finiteFloatSQL(values.Value(row), 64)
	case *array.String:
		return quoteString(values.Value(row), mode), nil
	case *array.LargeString:
		return quoteString(values.Value(row), mode), nil
	case *array.StringView:
		return quoteString(values.Value(row), mode), nil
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
		if typeInfo.TimeZone == "" {
			value := values.Value(row).ToTime(typeInfo.Unit).Format("2006-01-02 15:04:05.999999")
			return "TIMESTAMP_NTZ '" + value + "'", nil
		}
		// ToTime always yields UTC regardless of the type's TimeZone, so the
		// literal must carry an explicit zone or the server would re-anchor it to
		// the session timezone.
		value := values.Value(row).ToTime(typeInfo.Unit).Format("2006-01-02T15:04:05.999999Z")
		return "TIMESTAMP '" + value + "'", nil
	case *array.Time32:
		typeInfo := values.DataType().(*arrow.Time32Type)
		return quoteString(values.Value(row).ToTime(typeInfo.Unit).Format("15:04:05.000000000"), mode), nil
	case *array.Time64:
		typeInfo := values.DataType().(*arrow.Time64Type)
		return quoteString(values.Value(row).ToTime(typeInfo.Unit).Format("15:04:05.000000000"), mode), nil
	case *array.Decimal32:
		return decimalSQL(values.DataType(), values.Value(row).ToString(decimalScale(values.DataType())), mode)
	case *array.Decimal64:
		return decimalSQL(values.DataType(), values.Value(row).ToString(decimalScale(values.DataType())), mode)
	case *array.Decimal128:
		return decimalSQL(values.DataType(), values.Value(row).ToString(decimalScale(values.DataType())), mode)
	case *array.Decimal256:
		return decimalSQL(values.DataType(), values.Value(row).ToString(decimalScale(values.DataType())), mode)
	default:
		return "", fmt.Errorf("unsupported Arrow type %s", column.DataType())
	}
}

func finiteFloatSQL(value float64, bitSize int) (string, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "", fmt.Errorf("non-finite floating-point value %v is not supported", value)
	}
	return strconv.FormatFloat(value, 'g', -1, bitSize), nil
}

func decimalScale(dataType arrow.DataType) int32 {
	return dataType.(arrow.DecimalType).GetScale()
}

func decimalSQL(dataType arrow.DataType, value string, mode escapeMode) (string, error) {
	decimalType, ok := dataType.(arrow.DecimalType)
	if !ok {
		return "", fmt.Errorf("arrow type %s is not decimal", dataType)
	}
	if err := checkDecimalPrecision(dataType); err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"CAST(%s AS DECIMAL(%d, %d))",
		quoteString(value, mode),
		decimalType.GetPrecision(),
		decimalType.GetScale(),
	), nil
}

// escapeMode is the string-literal convention the server parses statements
// under, set per connection with the cz.sql.string.literal.escape.mode
// parameter. goclickzetta declares it to the server on every job, so literals
// the driver writes must follow the same convention.
type escapeMode int

const (
	// escapeBackslash: a backslash escapes ' and \ (the server default).
	escapeBackslash escapeMode = iota
	// escapeQuote: ' is doubled and a backslash is an ordinary character.
	escapeQuote
)

// escapeModeParam is the connection parameter that selects the convention.
const escapeModeParam = "cz.sql.string.literal.escape.mode"

// parseEscapeMode accepts the values goclickzetta accepts for escapeModeParam.
// quote_backslash treats a backslash as an escape too, so it is written like
// backslash.
func parseEscapeMode(value string) (escapeMode, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "backslash", "0", "1", "quote_backslash", "3":
		return escapeBackslash, nil
	case "quote", "2":
		return escapeQuote, nil
	default:
		return escapeBackslash, fmt.Errorf("unsupported %s value %q; expected backslash, quote, or quote_backslash", escapeModeParam, value)
	}
}

func quoteString(value string, mode escapeMode) string {
	if mode == escapeQuote {
		return "'" + strings.ReplaceAll(value, "'", "''") + "'"
	}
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
