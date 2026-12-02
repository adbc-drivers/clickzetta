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
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/clickzetta/goclickzetta"
)

func TestCloneConfigDeepCopiesParams(t *testing.T) {
	catalog := "catalog_a"
	original := &goclickzetta.Config{Params: map[string]*string{
		"catalog": &catalog,
		"empty":   nil,
	}}

	cloned := cloneConfig(original)
	*cloned.Params["catalog"] = "catalog_b"
	cloned.Params["new"] = &catalog

	if actual := *original.Params["catalog"]; actual != "catalog_a" {
		t.Fatalf("clone mutated original catalog: %q", actual)
	}
	if _, exists := original.Params["new"]; exists {
		t.Fatal("clone mutated original parameter map")
	}
	if cloned.Params["empty"] != nil {
		t.Fatal("clone did not preserve nil parameter value")
	}
}

func TestDatabaseOptionsRoundTrip(t *testing.T) {
	database := &databaseImpl{cfg: &goclickzetta.Config{}}
	options := map[string]string{
		OptionService:        "service.example",
		OptionWorkspace:      "workspace",
		OptionInstance:       "instance",
		OptionVirtualCluster: "vcluster",
		OptionSchema:         "schema",
		OptionProtocol:       "https",
		OptionUsername:       "user",
		OptionPassword:       "password",
	}

	for key, expected := range options {
		if err := database.SetOption(t.Context(), key, expected); err != nil {
			t.Fatalf("SetOption(%q) failed: %v", key, err)
		}
		if key == OptionPassword {
			continue
		}
		actual, err := database.GetOption(t.Context(), key)
		if err != nil {
			t.Fatalf("GetOption(%q) failed: %v", key, err)
		}
		if actual != expected {
			t.Fatalf("GetOption(%q) = %q, want %q", key, actual, expected)
		}
	}

	uri, err := database.GetOption(t.Context(), adbc.OptionKeyURI)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(uri, options[OptionPassword]) {
		t.Fatalf("generated URI exposes the password: %q", uri)
	}
	// The URI is password-redacted and ParseDSN requires one, so restore it to
	// check that the rest of the configuration survived.
	parsed, err := goclickzetta.ParseDSN(strings.Replace(uri, "user@", "user:password@", 1))
	if err != nil {
		t.Fatalf("generated URI is invalid: %v", err)
	}
	if parsed.Workspace != options[OptionWorkspace] || parsed.Schema != options[OptionSchema] {
		t.Fatalf("generated URI lost configuration: %#v", parsed)
	}
}

func TestDatabaseGetOptionDoesNotExposePassword(t *testing.T) {
	database := &databaseImpl{cfg: &goclickzetta.Config{
		UserName: "user",
		Password: "s3cret",
		Protocol: "https",
		Service:  "service.example",
	}}

	_, err := database.GetOption(t.Context(), OptionPassword)
	var adbcErr adbc.Error
	if !errors.As(err, &adbcErr) || adbcErr.Code != adbc.StatusNotFound {
		t.Fatalf("GetOption(password) error = %v, want StatusNotFound", err)
	}

	uri, err := database.GetOption(t.Context(), adbc.OptionKeyURI)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(uri, "s3cret") {
		t.Fatalf("URI exposes the password: %q", uri)
	}
	if database.cfg.Password != "s3cret" {
		t.Fatal("redacting the URI mutated the stored password")
	}
}

func TestAppendDescribedColumnsToleratesNonStringComment(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	// An all-null comment column can come back typed as Null; that must drop
	// the remarks rather than fail the whole describe.
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "column_name", Type: arrow.BinaryTypes.String},
		{Name: "data_type", Type: arrow.BinaryTypes.String},
		{Name: "comment", Type: arrow.Null, Nullable: true},
	}, nil)
	builder := array.NewRecordBuilder(allocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.StringBuilder).Append("id")
	builder.Field(1).(*array.StringBuilder).Append("INT")
	builder.Field(2).(*array.NullBuilder).AppendNull()
	record := builder.NewRecordBatch()
	defer record.Release()

	var ordinal int32
	columns, err := appendDescribedColumns(nil, record, map[string]struct{}{}, &ordinal, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(columns) != 1 || columns[0].ColumnName != "id" || columns[0].Remarks != nil {
		t.Fatalf("unexpected columns: %+v", columns)
	}
}

func TestClosedConnectionOperationsReturnErrors(t *testing.T) {
	connection := &connectionImpl{}

	if _, err := connection.NewStatement(t.Context()); err == nil {
		t.Fatal("NewStatement unexpectedly succeeded on a closed connection")
	}
	if _, err := connection.GetCurrentCatalog(t.Context()); err == nil {
		t.Fatal("GetCurrentCatalog unexpectedly succeeded on a closed connection")
	}
	if _, err := connection.GetCurrentDbSchema(t.Context()); err == nil {
		t.Fatal("GetCurrentDbSchema unexpectedly succeeded on a closed connection")
	}
	if _, err := connection.ListTableTypes(context.Background()); err == nil {
		t.Fatal("ListTableTypes unexpectedly succeeded on a closed connection")
	}
	if err := connection.PrepareDriverInfo(context.Background(), []adbc.InfoCode{adbc.InfoDriverName}); err == nil {
		t.Fatal("PrepareDriverInfo unexpectedly succeeded on a closed connection")
	}
}

func TestSetSqlQueryClearsIngestAndBindingState(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	builder := array.NewRecordBuilder(allocator, arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil))
	builder.Field(0).(*array.Int64Builder).Append(1)
	record := builder.NewRecordBatch()
	builder.Release()

	statement := statementImpl{ingestOptions: driverbase.NewBulkIngestOptions()}
	statement.ingestOptions.TableName = "target"
	statement.bound = record
	record.Retain()

	if err := statement.SetSqlQuery(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if statement.ingestOptions.IsSet() {
		t.Fatal("SetSqlQuery did not clear bulk ingestion mode")
	}
	if statement.bound != nil || statement.boundStream != nil {
		t.Fatal("SetSqlQuery did not clear bound parameters")
	}
	record.Release()
}

func TestBindQueryIgnoresPlaceholdersInCommentsAndQuotes(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.PrimitiveTypes.Int64},
		{Name: "second", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	builder := array.NewRecordBuilder(allocator, schema)
	builder.Field(0).(*array.Int64Builder).Append(10)
	builder.Field(1).(*array.Int64Builder).Append(20)
	record := builder.NewRecordBatch()
	builder.Release()
	defer record.Release()

	query := "SELECT ? -- ignored ?\n, /* ignored ? */ ? AS value, '?' AS literal"
	actual, err := bindQuery(query, record, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	expected := "SELECT 10 -- ignored ?\n, /* ignored ? */ 20 AS value, '?' AS literal"
	if actual != expected {
		t.Fatalf("bindQuery() = %q, want %q", actual, expected)
	}
}

func TestArrowValueSQLPreservesTimestampTimezone(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	dataType := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Asia/Shanghai"}
	builder := array.NewTimestampBuilder(allocator, dataType)
	builder.Append(arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 123456000, time.UTC).UnixMicro()))
	values := builder.NewTimestampArray()
	builder.Release()
	defer values.Release()

	actual, err := arrowValueSQL(values, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	expected := "TIMESTAMP '2024-01-01T00:00:00.123456Z'"
	if actual != expected {
		t.Fatalf("arrowValueSQL() = %q, want %q", actual, expected)
	}
}

func TestArrowValueSQLRejectsNonFiniteFloats(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		builder := array.NewFloat64Builder(allocator)
		builder.Append(value)
		values := builder.NewFloat64Array()
		builder.Release()

		if _, err := arrowValueSQL(values, 0, escapeBackslash); err == nil {
			values.Release()
			t.Fatalf("arrowValueSQL(%v) unexpectedly succeeded", value)
		}
		values.Release()
	}
}

func TestArrowValueSQLNormalizesTimePrecision(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	time32Builder := array.NewTime32Builder(allocator, &arrow.Time32Type{Unit: arrow.Second})
	time32Builder.Append(arrow.Time32(12*60*60 + 34*60 + 56))
	time32Values := time32Builder.NewTime32Array()
	time32Builder.Release()
	defer time32Values.Release()

	time64Builder := array.NewTime64Builder(allocator, &arrow.Time64Type{Unit: arrow.Nanosecond})
	time64Builder.Append(arrow.Time64((12*60*60 + 34*60 + 56) * int(time.Second)))
	time64Values := time64Builder.NewTime64Array()
	time64Builder.Release()
	defer time64Values.Release()

	time32Literal, err := arrowValueSQL(time32Values, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	time64Literal, err := arrowValueSQL(time64Values, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	if time32Literal != time64Literal {
		t.Fatalf("normalized literals differ: %q != %q", time32Literal, time64Literal)
	}
	if time32Literal != "'12:34:56.000000000'" {
		t.Fatalf("unexpected normalized time literal: %q", time32Literal)
	}
}

// describeBatch builds a DESC TABLE-shaped batch so the ordinal bookkeeping can
// be exercised without a live connection.
func describeBatch(t *testing.T, allocator memory.Allocator, names ...string) arrow.RecordBatch {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "column_name", Type: arrow.BinaryTypes.String},
		{Name: "data_type", Type: arrow.BinaryTypes.String},
	}, nil)
	builder := array.NewRecordBuilder(allocator, schema)
	defer builder.Release()
	for _, name := range names {
		builder.Field(0).(*array.StringBuilder).Append(name)
		builder.Field(1).(*array.StringBuilder).Append("INT")
	}
	return builder.NewRecordBatch()
}

func ordinalsOf(columns []driverbase.ColumnInfo) map[string]int32 {
	ordinals := make(map[string]int32, len(columns))
	for _, column := range columns {
		ordinals[column.ColumnName] = *column.OrdinalPosition
	}
	return ordinals
}

func TestAppendDescribedColumnsSkipsOrdinalForDuplicateRows(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	// ClickZetta repeats partition columns in DESC output; a repeat must not
	// consume an ordinal, or every later column is reported one position high.
	record := describeBatch(t, allocator, "id", "dt", "dt", "amount")
	defer record.Release()

	var ordinal int32
	columns, err := appendDescribedColumns(nil, record, map[string]struct{}{}, &ordinal, nil)
	if err != nil {
		t.Fatal(err)
	}

	expected := map[string]int32{"id": 1, "dt": 2, "amount": 3}
	if actual := ordinalsOf(columns); !maps.Equal(actual, expected) {
		t.Fatalf("ordinals = %v, want %v", actual, expected)
	}
}

func TestAppendDescribedColumnsKeepsOrdinalForFilteredColumns(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	// A filtered-out column still occupies its position in the table, so the
	// surviving column must report its true 1-based position.
	record := describeBatch(t, allocator, "id", "dt", "amount")
	defer record.Release()

	filter := "amount"
	var ordinal int32
	columns, err := appendDescribedColumns(nil, record, map[string]struct{}{}, &ordinal, &filter)
	if err != nil {
		t.Fatal(err)
	}

	expected := map[string]int32{"amount": 3}
	if actual := ordinalsOf(columns); !maps.Equal(actual, expected) {
		t.Fatalf("ordinals = %v, want %v", actual, expected)
	}
}

func TestAppendDescribedColumnsCarriesOrdinalAcrossBatches(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	first := describeBatch(t, allocator, "id", "dt")
	defer first.Release()
	second := describeBatch(t, allocator, "dt", "amount")
	defer second.Release()

	seen := make(map[string]struct{})
	var ordinal int32
	columns, err := appendDescribedColumns(nil, first, seen, &ordinal, nil)
	if err != nil {
		t.Fatal(err)
	}
	columns, err = appendDescribedColumns(columns, second, seen, &ordinal, nil)
	if err != nil {
		t.Fatal(err)
	}

	expected := map[string]int32{"id": 1, "dt": 2, "amount": 3}
	if actual := ordinalsOf(columns); !maps.Equal(actual, expected) {
		t.Fatalf("ordinals = %v, want %v", actual, expected)
	}
}

func TestClickZettaTypeMapsEveryDecimalWidth(t *testing.T) {
	// A per-width switch silently mapped Decimal32/Decimal64 to STRING, so
	// CREATE TABLE succeeded with the wrong type and the insert then failed.
	for _, testCase := range []struct {
		dataType arrow.DataType
		expected string
	}{
		{&arrow.Decimal32Type{Precision: 9, Scale: 2}, "DECIMAL(9, 2)"},
		{&arrow.Decimal64Type{Precision: 18, Scale: 4}, "DECIMAL(18, 4)"},
		{&arrow.Decimal128Type{Precision: 38, Scale: 10}, "DECIMAL(38, 10)"},
		{&arrow.Decimal256Type{Precision: 38, Scale: 20}, "DECIMAL(38, 20)"},
	} {
		if actual := clickZettaType(testCase.dataType); actual != testCase.expected {
			t.Errorf("clickZettaType(%s) = %q, want %q", testCase.dataType, actual, testCase.expected)
		}
	}
}

func TestIngestSchemaAcceptsDictionaryColumns(t *testing.T) {
	// Values were already decoded on insert, but the schema check and CREATE
	// TABLE rejected the dictionary type itself before any row was written.
	for _, testCase := range []struct {
		valueType arrow.DataType
		expected  string
	}{
		{arrow.BinaryTypes.String, "STRING"},
		{arrow.BinaryTypes.LargeString, "STRING"},
		{&arrow.Decimal128Type{Precision: 10, Scale: 2}, "DECIMAL(10, 2)"},
	} {
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: testCase.valueType}
		schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType, Nullable: true}}, nil)
		if err := checkIngestSchema(schema); err != nil {
			t.Errorf("checkIngestSchema(%s) = %v, want nil", dictType, err)
		}
		if actual := clickZettaType(dictType); actual != testCase.expected {
			t.Errorf("clickZettaType(%s) = %q, want %q", dictType, actual, testCase.expected)
		}
	}

	oversized := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: &arrow.Decimal256Type{Precision: 50, Scale: 0}}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: oversized}}, nil)
	if err := checkIngestSchema(schema); err == nil {
		t.Error("dictionary of an oversized decimal was accepted")
	}
}

func TestArrowValueSQLEmitsFixedNotationDecimals(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	dataType := &arrow.Decimal128Type{Precision: 38, Scale: 10}
	builder := array.NewDecimal128Builder(allocator, dataType)
	for _, text := range []string{"-0.0000000001", "1.5"} {
		value, err := decimal128.FromString(text, dataType.Precision, dataType.Scale)
		if err != nil {
			t.Fatal(err)
		}
		builder.Append(value)
	}
	values := builder.NewDecimal128Array()
	builder.Release()
	defer values.Release()

	// ValueStr renders this as "-1e-10", which SQL types as approximate floating
	// point rather than exact decimal.
	actual, err := arrowValueSQL(values, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	expected := "CAST('-0.0000000001' AS DECIMAL(38, 10))"
	if actual != expected {
		t.Fatalf("arrowValueSQL() = %q, want %q", actual, expected)
	}

	// The declared scale must survive into the literal.
	actual, err = arrowValueSQL(values, 1, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	expected = "CAST('1.5000000000' AS DECIMAL(38, 10))"
	if actual != expected {
		t.Fatalf("arrowValueSQL() = %q, want %q", actual, expected)
	}
}

func TestArrowValueSQLSupportsNarrowDecimals(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	dataType := &arrow.Decimal32Type{Precision: 9, Scale: 2}
	builder := array.NewDecimal32Builder(allocator, dataType)
	value, err := decimal.Decimal32FromString("-1.25", dataType.Precision, dataType.Scale)
	if err != nil {
		t.Fatal(err)
	}
	builder.Append(value)
	values := builder.NewArray()
	builder.Release()
	defer values.Release()

	actual, err := arrowValueSQL(values, 0, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	if expected := "CAST('-1.25' AS DECIMAL(9, 2))"; actual != expected {
		t.Fatalf("arrowValueSQL() = %q, want %q", actual, expected)
	}
}

func TestCheckIngestSchemaRejectsOversizedDecimalPrecision(t *testing.T) {
	// Arrow Decimal256 allows precision up to 76; ClickZetta caps DECIMAL at 38.
	// Rejecting up front avoids a CREATE TABLE that the insert can never fill.
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "amount", Type: &arrow.Decimal256Type{Precision: 76, Scale: 20}},
	}, nil)

	err := checkIngestSchema(schema)
	if err == nil {
		t.Fatal("checkIngestSchema unexpectedly accepted precision 76")
	}
	if !strings.Contains(err.Error(), "amount") {
		t.Fatalf("error does not name the offending column: %v", err)
	}

	valid := arrow.NewSchema([]arrow.Field{
		{Name: "amount", Type: &arrow.Decimal128Type{Precision: 38, Scale: 10}},
	}, nil)
	if err := checkIngestSchema(valid); err != nil {
		t.Fatalf("checkIngestSchema rejected a valid schema: %v", err)
	}
}

func TestCheckIngestSchemaRejectsUnsupportedTypes(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "items", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)},
	}, nil)

	err := checkIngestSchema(schema)
	if err == nil {
		t.Fatal("checkIngestSchema unexpectedly accepted a list column")
	}
	if !strings.Contains(err.Error(), "items") || !strings.Contains(err.Error(), "unsupported Arrow type") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestReadTablesRejectsMalformedOptionalColumns(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "table_name", Type: arrow.BinaryTypes.String},
		{Name: "is_view", Type: arrow.BinaryTypes.String},
	}, nil)
	builder := array.NewRecordBuilder(allocator, schema)
	builder.Field(0).(*array.StringBuilder).Append("orders")
	builder.Field(1).(*array.StringBuilder).Append("false")
	record := builder.NewRecordBatch()
	builder.Release()

	reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{record})
	record.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()

	if _, err := readTables(reader, nil); err == nil {
		t.Fatal("readTables unexpectedly accepted a string is_view column")
	}
}

func TestFilterTablesByTypeDoesNotMutateInput(t *testing.T) {
	tables := []driverbase.TableInfo{
		{TableName: "orders", TableType: "TABLE"},
		{TableName: "orders_view", TableType: "VIEW"},
		{TableName: "shipments", TableType: "TABLE"},
	}

	filtered := filterTablesByType(tables, newTableTypeFilter([]string{"TABLE"}))
	if len(filtered) != 2 {
		t.Fatalf("unexpected filtered tables: %+v", filtered)
	}
	// The caller's slice must survive filtering so a second filter pass over the
	// same input stays correct.
	if tables[1].TableName != "orders_view" {
		t.Fatalf("filterTablesByType mutated its input: %+v", tables)
	}

	views := filterTablesByType(tables, newTableTypeFilter([]string{"VIEW"}))
	if len(views) != 1 || views[0].TableName != "orders_view" {
		t.Fatalf("unexpected second filter result: %+v", views)
	}
}

func TestFilterTablesByType(t *testing.T) {
	tables := []driverbase.TableInfo{
		{TableName: "orders", TableType: "TABLE"},
		{TableName: "orders_view", TableType: "VIEW"},
	}

	filtered := filterTablesByType(tables, newTableTypeFilter([]string{"view"}))
	if len(filtered) != 1 || filtered[0].TableName != "orders_view" {
		t.Fatalf("unexpected filtered tables: %+v", filtered)
	}
}

func TestIsDuplicateJobError(t *testing.T) {
	if !isDuplicateJobError(fmt.Errorf("CZLH-60007: Job already submitted")) {
		t.Fatal("duplicate job error was not recognized")
	}
	if isDuplicateJobError(fmt.Errorf("some other error")) {
		t.Fatal("unrelated error was recognized as a duplicate job")
	}
}

func TestParseClickZettaType(t *testing.T) {
	// Expected types are what SELECT * actually yields for each column type;
	// GetTableSchema must agree or callers allocate the wrong buffers.
	for _, testCase := range []struct {
		text     string
		expected arrow.DataType
	}{
		{"bigint", arrow.PrimitiveTypes.Int64},
		{"tinyint", arrow.PrimitiveTypes.Int8},
		{"smallint", arrow.PrimitiveTypes.Int16},
		{"int", arrow.PrimitiveTypes.Int32},
		{"float", arrow.PrimitiveTypes.Float32},
		{"double", arrow.PrimitiveTypes.Float64},
		{"boolean", arrow.FixedWidthTypes.Boolean},
		{"string", arrow.BinaryTypes.String},
		{"binary", arrow.BinaryTypes.Binary},
		{"date", arrow.FixedWidthTypes.Date32},
		{"decimal(10,2)", &arrow.Decimal128Type{Precision: 10, Scale: 2}},
		{"timestamp_ntz", &arrow.TimestampType{Unit: arrow.Microsecond}},
		{"timestamp_ltz", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
		{"array<int>", arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"map<string,int>", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)},
		{"struct<a:int>", arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true})},
	} {
		actual, err := parseClickZettaType(testCase.text)
		if err != nil {
			t.Fatalf("parseClickZettaType(%q) failed: %v", testCase.text, err)
		}
		if !arrow.TypeEqual(actual, testCase.expected) {
			t.Errorf("parseClickZettaType(%q) = %s, want %s", testCase.text, actual, testCase.expected)
		}
	}
}

func TestArrowTypeFromClickZettaHonorsNotNull(t *testing.T) {
	// DESC TABLE reports "bigint not null"; the suffix marks the column
	// non-nullable rather than being part of the type name.
	dataType, nullable, err := arrowTypeFromClickZetta("id", "bigint not null")
	if err != nil {
		t.Fatal(err)
	}
	if !arrow.TypeEqual(dataType, arrow.PrimitiveTypes.Int64) {
		t.Fatalf("unexpected type: %s", dataType)
	}
	if nullable {
		t.Fatal("NOT NULL column reported as nullable")
	}

	_, nullable, err = arrowTypeFromClickZetta("name", "string")
	if err != nil {
		t.Fatal(err)
	}
	if !nullable {
		t.Fatal("nullable column reported as NOT NULL")
	}
}

func TestArrowTypeFromClickZettaRejectsUnparsableTypes(t *testing.T) {
	for _, text := range []string{"", "decimal(10)", "array<"} {
		if _, _, err := arrowTypeFromClickZetta("col", text); err == nil {
			t.Errorf("arrowTypeFromClickZetta(%q) unexpectedly succeeded", text)
		}
	}
}

func TestIsMissingTableError(t *testing.T) {
	if !isMissingTableError(errors.New("CZLH-42000:[1,12] Semantic analysis exception - table or view not found - catalog.schema.table")) {
		t.Fatal("missing-table error was not recognized")
	}
	if isMissingTableError(errors.New("some other error")) || isMissingTableError(nil) {
		t.Fatal("unrelated error was recognized as a missing table")
	}
}

func TestRedactedDSNSkipsNilParams(t *testing.T) {
	// DSN dereferences every parameter value, so a nil entry would panic.
	catalog := "workspace_from_param"
	database := &databaseImpl{cfg: &goclickzetta.Config{
		UserName: "user",
		Password: "s3cret",
		Protocol: "https",
		Service:  "service.example",
		Params:   map[string]*string{"catalog": &catalog, "unset": nil},
	}}

	uri, err := database.GetOption(t.Context(), adbc.OptionKeyURI)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(uri, "s3cret") {
		t.Fatalf("URI exposes the password: %q", uri)
	}
	if !strings.Contains(uri, "catalog=workspace_from_param") {
		t.Fatalf("URI dropped a populated parameter: %q", uri)
	}
	if strings.Contains(uri, "unset") {
		t.Fatalf("URI rendered a nil parameter: %q", uri)
	}
}

func TestCountPlaceholdersIgnoresLiteralsAndComments(t *testing.T) {
	for _, testCase := range []struct {
		query    string
		expected int
	}{
		{"SELECT 1", 0},
		{"SELECT ?", 1},
		{"SELECT ?, ?", 2},
		{"SELECT '?' AS literal", 0},
		{"SELECT 'a''?b' AS literal", 0},
		{`SELECT "?" AS ident`, 0},
		{"SELECT `?` FROM t", 0},
		{"SELECT 1 -- trailing ?\n", 0},
		{"SELECT /* ? */ 1", 0},
		{"SELECT ? -- ?\n, ?", 2},
		{"SELECT '\\'?', ?", 1},
	} {
		if actual := countPlaceholders(testCase.query, escapeBackslash); actual != testCase.expected {
			t.Errorf("countPlaceholders(%q) = %d, want %d", testCase.query, actual, testCase.expected)
		}
	}
}

func TestRequireBindingRejectsUnboundPlaceholders(t *testing.T) {
	statement := statementImpl{conn: &connectionImpl{}, ingestOptions: driverbase.NewBulkIngestOptions()}
	statement.query = "SELECT ?"
	if err := statement.requireBinding(); err == nil {
		t.Fatal("unbound query with placeholders was accepted")
	}

	// A query without placeholders needs no binding.
	statement.query = "SELECT 1"
	if err := statement.requireBinding(); err != nil {
		t.Fatalf("unbound query without placeholders was rejected: %v", err)
	}
}

func TestBindQueryStaysAvailableForRepeatedExecution(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	builder := array.NewRecordBuilder(allocator, arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil))
	builder.Field(0).(*array.Int64Builder).Append(7)
	record := builder.NewRecordBatch()
	builder.Release()

	statement := statementImpl{ingestOptions: driverbase.NewBulkIngestOptions()}
	if err := statement.Bind(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	record.Release()

	// Executing consumes the binding only for streams; a RecordBatch survives so
	// the same parameters can be executed again.
	statement.releaseConsumedStream()
	if statement.bound == nil {
		t.Fatal("releaseConsumedStream dropped a bound RecordBatch")
	}
	statement.releaseBinding()
	if statement.bound != nil {
		t.Fatal("releaseBinding did not drop the bound RecordBatch")
	}
}

func TestArrowValueSQLDecodesDictionaryAndNull(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	builder := array.NewDictionaryBuilder(allocator, dictType).(*array.BinaryDictionaryBuilder)
	defer builder.Release()
	if err := builder.AppendString("b"); err != nil {
		t.Fatal(err)
	}
	builder.AppendNull()
	if err := builder.AppendString("a"); err != nil {
		t.Fatal(err)
	}
	values := builder.NewArray()
	defer values.Release()

	for row, expected := range []string{"'b'", "NULL", "'a'"} {
		actual, err := arrowValueSQL(values, row, escapeBackslash)
		if err != nil {
			t.Fatal(err)
		}
		if actual != expected {
			t.Errorf("row %d: arrowValueSQL() = %q, want %q", row, actual, expected)
		}
	}

	nulls := array.NewNull(1)
	defer nulls.Release()
	if actual, err := arrowValueSQL(nulls, 0, escapeBackslash); err != nil || actual != "NULL" {
		t.Fatalf("arrowValueSQL(null) = %q, %v; want NULL", actual, err)
	}
}

func TestStatementUnknownOptionIsNotFound(t *testing.T) {
	statement := statementImpl{ingestOptions: driverbase.NewBulkIngestOptions()}
	checks := []func() error{
		func() error { _, err := statement.GetOption(t.Context(), "missing"); return err },
		func() error { _, err := statement.GetOptionBytes(t.Context(), "missing"); return err },
		func() error { _, err := statement.GetOptionInt(t.Context(), "missing"); return err },
		func() error { _, err := statement.GetOptionDouble(t.Context(), "missing"); return err },
	}
	for index, check := range checks {
		var adbcErr adbc.Error
		if err := check(); !errors.As(err, &adbcErr) || adbcErr.Code != adbc.StatusNotFound {
			t.Errorf("getter %d: error = %v, want StatusNotFound", index, err)
		}
	}
}

func TestCheckIngestSchemaRejectsNegativeDecimalScale(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "value", Type: &arrow.Decimal128Type{Precision: 10, Scale: -2}},
	}, nil)
	if err := checkIngestSchema(schema); err == nil {
		t.Fatal("checkIngestSchema accepted a negative decimal scale")
	}
}

func TestIsAlreadyExistsError(t *testing.T) {
	if !isAlreadyExistsError(errors.New("CZLH-42000: Table or view catalog.schema.table already exists")) {
		t.Fatal("already-exists error was not recognized")
	}
	if isAlreadyExistsError(errors.New("some other error")) {
		t.Fatal("unrelated error was recognized as already-exists")
	}
}

func TestPATOptionIsWriteOnly(t *testing.T) {
	// clickzetta.pat is write-only: reading it back must return an error so the
	// token does not leak into logs via GetOption.
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)
	db, err := NewDriver(allocator).NewDatabaseWithContext(context.Background(), map[string]string{
		"clickzetta.service":   "https://example.com",
		"clickzetta.workspace": "w",
		"clickzetta.instance":  "i",
		"clickzetta.vcluster":  "v",
		"clickzetta.pat":       "secrettoken",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	gs, ok := db.(adbc.GetSetOptionsWithContext)
	if !ok {
		t.Fatal("database does not implement GetSetOptionsWithContext")
	}
	_, err = gs.GetOption(context.Background(), OptionPAT)
	if err == nil {
		t.Error("GetOption(OptionPAT) should return an error; PAT must be write-only")
	}
	// Writing and re-reading the URI must not expose the token.
	uri, err := gs.GetOption(context.Background(), adbc.OptionKeyURI)
	if err != nil {
		t.Fatalf("GetOption(URI): %v", err)
	}
	if strings.Contains(uri, "secrettoken") {
		t.Errorf("GetOption(URI) leaked the PAT: %q", uri)
	}
}
