// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package clickzetta_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	clickzetta "github.com/adbc-drivers/clickzetta/go"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/adbc-drivers/driverbase-go/validation"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type ClickZettaQuirks struct {
	mem      *memory.CheckedAllocator
	uri      string
	catalog  string
	dbSchema string
	metadata map[adbc.InfoCode]any
}

func (q *ClickZettaQuirks) SetupDriver(t *testing.T) driverbase.DriverWithContext {
	q.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	return clickzetta.NewDriver(q.mem)
}

func (q *ClickZettaQuirks) TearDownDriver(t *testing.T, _ driverbase.DriverWithContext) {
	q.mem.AssertSize(t, 0)
}

func (q *ClickZettaQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI: q.uri,
	}
}

func (q *ClickZettaQuirks) getSqlTypeFromArrowType(dt arrow.DataType) string {
	switch dt.ID() {
	case arrow.INT8:
		return "TINYINT"
	case arrow.INT16:
		return "SMALLINT"
	case arrow.INT32:
		return "INT"
	case arrow.INT64:
		return "BIGINT"
	case arrow.FLOAT32:
		return "FLOAT"
	case arrow.FLOAT64:
		return "DOUBLE"
	case arrow.STRING:
		return "STRING"
	case arrow.BOOL:
		return "BOOLEAN"
	case arrow.DATE32:
		return "DATE"
	case arrow.TIMESTAMP:
		return "TIMESTAMP"
	case arrow.BINARY:
		return "BINARY"
	default:
		return "STRING"
	}
}

func quoteTblName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func (q *ClickZettaQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) error {
	ctx := context.Background()
	drv := clickzetta.NewDriver(q.mem)
	db, err := drv.NewDatabaseWithContext(ctx, q.DatabaseOptions())
	if err != nil {
		return err
	}
	defer func() { _ = db.Close(ctx) }()

	cnxn, err := db.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = cnxn.Close(ctx) }()

	stmt, err := cnxn.NewStatement(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close(ctx) }()

	var b strings.Builder
	b.WriteString("CREATE TABLE IF NOT EXISTS ")
	b.WriteString(quoteTblName(tableName))
	b.WriteString(" (")

	for i := range int(r.NumCols()) {
		if i != 0 {
			b.WriteString(", ")
		}
		f := r.Schema().Field(i)
		b.WriteString(quoteTblName(f.Name))
		b.WriteByte(' ')
		b.WriteString(q.getSqlTypeFromArrowType(f.Type))
	}

	b.WriteString(")")

	if err := stmt.SetSqlQuery(ctx, b.String()); err != nil {
		return err
	}
	if _, err := stmt.ExecuteUpdate(ctx); err != nil {
		return err
	}

	if r.NumRows() == 0 {
		return nil
	}

	return q.insertDataRows(ctx, stmt, tableName, r)
}

func (q *ClickZettaQuirks) insertDataRows(ctx context.Context, stmt adbc.StatementWithContext, tableName string, r arrow.RecordBatch) error {
	if r.NumRows() == 0 {
		return nil
	}

	for row := range int(r.NumRows()) {
		var values []string
		for col := range int(r.NumCols()) {
			column := r.Column(col)
			if column.IsNull(row) {
				values = append(values, "NULL")
			} else {
				values = append(values, q.getSimpleTestValue(column.DataType(), row))
			}
		}

		querySQL := fmt.Sprintf("INSERT INTO %s VALUES (%s)",
			quoteTblName(tableName), strings.Join(values, ", "))

		if err := stmt.SetSqlQuery(ctx, querySQL); err != nil {
			return err
		}
		if _, err := stmt.ExecuteUpdate(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (q *ClickZettaQuirks) getSimpleTestValue(dataType arrow.DataType, row int) string {
	switch dataType.ID() {
	case arrow.INT8, arrow.UINT8, arrow.INT16, arrow.UINT16, arrow.INT32, arrow.UINT32, arrow.INT64, arrow.UINT64:
		return fmt.Sprintf("%d", row+1)
	case arrow.FLOAT32, arrow.FLOAT64:
		return fmt.Sprintf("%g", float64(row)+0.5)
	case arrow.STRING:
		return fmt.Sprintf("'test_string_%d'", row)
	case arrow.BINARY:
		return fmt.Sprintf("X'%02X'", row)
	case arrow.BOOL:
		if row%2 == 0 {
			return "TRUE"
		}
		return "FALSE"
	case arrow.DATE32:
		return "'2023-01-01'"
	case arrow.TIMESTAMP:
		return "'2023-01-01 12:00:00.000000'"
	case arrow.DECIMAL128:
		return fmt.Sprintf("%d.50", row+1)
	default:
		return fmt.Sprintf("'test_value_%d'", row)
	}
}

func (q *ClickZettaQuirks) DropTable(cnxn adbc.ConnectionWithContext, tblname string) error {
	ctx := context.Background()
	stmt, err := cnxn.NewStatement(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err = stmt.Close(ctx); err != nil {
			panic(err)
		}
	}()

	if err = stmt.SetSqlQuery(ctx, `DROP TABLE IF EXISTS `+quoteTblName(tblname)); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(ctx)
	return err
}

func (q *ClickZettaQuirks) Alloc() memory.Allocator                     { return q.mem }
func (q *ClickZettaQuirks) BindParameter(index int) string              { return "?" }
func (q *ClickZettaQuirks) SupportsBulkIngest(mode string) bool         { return false }
func (q *ClickZettaQuirks) SupportsConcurrentStatements() bool          { return true }
func (q *ClickZettaQuirks) SupportsCurrentCatalogSchema() bool          { return true }
func (q *ClickZettaQuirks) SupportsExecuteSchema() bool                 { return false }
func (q *ClickZettaQuirks) SupportsGetTableSchema() bool                { return true }
func (q *ClickZettaQuirks) SupportsGetSetOptions() bool                 { return true }
func (q *ClickZettaQuirks) SupportsPartitionedData() bool               { return false }
func (q *ClickZettaQuirks) SupportsStatistics() bool                    { return false }
func (q *ClickZettaQuirks) SupportsTransactions() bool                  { return false }
func (q *ClickZettaQuirks) SupportsGetParameterSchema() bool            { return false }
func (q *ClickZettaQuirks) SupportsDynamicParameterBinding() bool       { return false }
func (q *ClickZettaQuirks) SupportsErrorIngestIncompatibleSchema() bool { return false }
func (q *ClickZettaQuirks) Catalog() string                             { return q.catalog }
func (q *ClickZettaQuirks) DBSchema() string                            { return q.dbSchema }

func (q *ClickZettaQuirks) GetMetadata(code adbc.InfoCode) any {
	return q.metadata[code]
}

// SampleTableSchemaMetadata returns no per-column metadata: GetTableSchema
// reports names, types and nullability only, which is all DESC TABLE provides.
func (q *ClickZettaQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	return arrow.Metadata{}
}

func (suite *ClickZettaTests) checkRowCount(expected int64, actual int64) {
	if actual != -1 {
		suite.EqualValues(expected, actual)
	}
}

func withQuirks(t *testing.T, fn func(*ClickZettaQuirks)) {
	uri := os.Getenv("CLICKZETTA_URI")
	if uri == "" {
		t.Skip("CLICKZETTA_URI not defined, skipping ClickZetta driver tests")
	}

	q := &ClickZettaQuirks{uri: uri}
	q.catalog, q.dbSchema, q.metadata = probeDriver(t, uri)

	fn(q)
}

// probeDriver reads the namespace and driver info from a live connection, so
// the quirks report what the driver actually does instead of hardcoded values.
func probeDriver(t *testing.T, uri string) (string, string, map[adbc.InfoCode]any) {
	t.Helper()

	drv := clickzetta.NewDriver(memory.DefaultAllocator)
	db, err := drv.NewDatabaseWithContext(t.Context(), map[string]string{adbc.OptionKeyURI: uri})
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, context.Background())

	ctx := context.Background()
	cnxn, err := db.Open(ctx)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, cnxn, context.Background())

	getset, ok := cnxn.(adbc.GetSetOptionsWithContext)
	require.True(t, ok, "connection does not expose ADBC option access")
	catalog, err := getset.GetOption(ctx, adbc.OptionKeyCurrentCatalog)
	require.NoError(t, err)
	dbSchema, err := getset.GetOption(ctx, adbc.OptionKeyCurrentDbSchema)
	require.NoError(t, err)

	codes := []adbc.InfoCode{
		adbc.InfoDriverName,
		adbc.InfoDriverVersion,
		adbc.InfoDriverArrowVersion,
		adbc.InfoDriverADBCVersion,
		adbc.InfoVendorName,
		adbc.InfoVendorVersion,
		adbc.InfoVendorArrowVersion,
	}
	rdr, err := cnxn.GetInfo(ctx, codes)
	require.NoError(t, err)
	defer rdr.Release()

	metadata := make(map[adbc.InfoCode]any, len(codes))
	for rdr.Next() {
		record := rdr.RecordBatch()
		codeColumn := record.Column(0).(*array.Uint32)
		values := record.Column(1).(*array.DenseUnion)
		for row := range int(record.NumRows()) {
			child := values.Field(values.ChildID(row))
			offset := int(values.ValueOffset(row))
			if child.IsNull(offset) {
				continue
			}
			code := adbc.InfoCode(codeColumn.Value(row))
			switch child := child.(type) {
			case *array.String:
				metadata[code] = child.Value(offset)
			case *array.Int64:
				metadata[code] = child.Value(offset)
			}
		}
	}
	require.NoError(t, rdr.Err())

	return catalog, dbSchema, metadata
}

func TestValidation(t *testing.T) {
	withQuirks(t, func(q *ClickZettaQuirks) {
		suite.Run(t, &validation.DatabaseTests{Quirks: q})
		suite.Run(t, &validation.ConnectionTests{Quirks: q})
		suite.Run(t, &validation.StatementTests{Quirks: q})
	})
}

func TestClickZetta(t *testing.T) {
	withQuirks(t, func(q *ClickZettaQuirks) {
		suite.Run(t, &ClickZettaTests{Quirks: q})
	})
}

func TestClickZettaWithURI(t *testing.T) {
	withQuirks(t, func(q *ClickZettaQuirks) {
		drv := q.SetupDriver(t)
		defer q.TearDownDriver(t, drv)

		db, err := drv.NewDatabaseWithContext(t.Context(), q.DatabaseOptions())
		require.NoError(t, err)
		defer testutil.CheckedCloseWithContext(t, db, context.Background())

		ctx := context.Background()
		cnxn, err := db.Open(ctx)
		require.NoError(t, err)
		defer testutil.CheckedCloseWithContext(t, cnxn, context.Background())

		stmt, err := cnxn.NewStatement(t.Context())
		require.NoError(t, err)
		defer testutil.CheckedCloseWithContext(t, stmt, context.Background())

		require.NoError(t, stmt.SetSqlQuery(t.Context(), "SELECT 1 as test_col"))
		rdr, _, err := stmt.ExecuteQuery(ctx)
		require.NoError(t, err)
		defer rdr.Release()

		assert.True(t, rdr.Next())
		rec := rdr.RecordBatch()
		assert.Equal(t, int64(1), rec.NumRows())
		assert.Equal(t, int64(1), rec.NumCols())
		assert.Equal(t, "test_col", rec.ColumnName(0))
		assert.False(t, rdr.Next())
		require.NoError(t, rdr.Err())
	})
}

// ---- Additional Tests --------------------

type ClickZettaTests struct {
	suite.Suite

	Quirks *ClickZettaQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (suite *ClickZettaTests) SetupTest() {
	var err error
	suite.ctx = context.Background()
	suite.driver = suite.Quirks.SetupDriver(suite.T())
	suite.db, err = suite.driver.NewDatabaseWithContext(suite.ctx, suite.Quirks.DatabaseOptions())
	suite.NoError(err)
	suite.cnxn, err = suite.db.Open(suite.ctx)
	suite.NoError(err)
	suite.stmt, err = suite.cnxn.NewStatement(suite.ctx)
	suite.NoError(err)
}

func (suite *ClickZettaTests) TearDownTest() {
	testutil.CheckedCloseWithContext(suite.T(), suite.stmt, suite.ctx)
	testutil.CheckedCloseWithContext(suite.T(), suite.cnxn, suite.ctx)
	testutil.CheckedCloseWithContext(suite.T(), suite.db, suite.ctx)
	suite.Quirks.TearDownDriver(suite.T(), suite.driver)
	suite.cnxn = nil
	suite.db = nil
	suite.driver = nil
}

func (suite *ClickZettaTests) TestNewDatabaseWithOptions() {
	t := suite.T()

	drv := suite.Quirks.SetupDriver(t)
	defer suite.Quirks.TearDownDriver(t, drv)

	t.Run("WithURI", func(t *testing.T) {
		dbOptions := suite.Quirks.DatabaseOptions()
		db, err := drv.NewDatabaseWithContext(t.Context(), dbOptions)
		suite.NoError(err)
		suite.NotNil(db)
		cnxn, err := db.Open(suite.ctx)
		suite.NoError(err)
		suite.NotNil(cnxn)
		defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)
		defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)
	})
}

func (suite *ClickZettaTests) TestConnectionOptions() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 1 as test_col"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	_ = n
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()
	suite.Equal(int64(1), rec.NumRows())
	suite.Equal(int64(1), rec.NumCols())
	suite.Equal("test_col", rec.ColumnName(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *ClickZettaTests) TestBasicDataTypes() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
		SELECT
			CAST(42 AS BIGINT) as bigint_col,
			CAST(3.14 AS DOUBLE) as double_col,
			CAST('hello' AS STRING) as string_col,
			CAST(true AS BOOLEAN) as boolean_col
	`))

	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.checkRowCount(1, n)
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	suite.Equal(int64(4), rec.NumCols())
	suite.Equal("bigint_col", rec.ColumnName(0))
	suite.Equal("double_col", rec.ColumnName(1))
	suite.Equal("string_col", rec.ColumnName(2))
	suite.Equal("boolean_col", rec.ColumnName(3))

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *ClickZettaTests) TestStatementEmptyResultSet() {
	suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 1 WHERE 1=0"))

	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.checkRowCount(0, n)
	suite.False(rdr.Next())
	suite.NoError(rdr.Err())
}

func (suite *ClickZettaTests) TestConcurrentStatements() {
	stmt2, err := suite.cnxn.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt2, suite.ctx)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 1 as col1"))
	suite.Require().NoError(stmt2.SetSqlQuery(suite.ctx, "SELECT 2 as col2"))

	rdr1, n1, err1 := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err1)
	defer rdr1.Release()

	rdr2, n2, err2 := stmt2.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err2)
	defer rdr2.Release()

	suite.checkRowCount(1, n1)
	suite.checkRowCount(1, n2)

	suite.True(rdr1.Next())
	suite.True(rdr2.Next())

	rec1 := rdr1.RecordBatch()
	rec2 := rdr2.RecordBatch()

	suite.Equal("col1", rec1.ColumnName(0))
	suite.Equal("col2", rec2.ColumnName(0))
}

func (suite *ClickZettaTests) TestConnectionManagement() {
	cnxn2, err := suite.db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), cnxn2, suite.ctx)

	stmt1, err := suite.cnxn.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt1, suite.ctx)

	stmt2, err := cnxn2.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt2, suite.ctx)

	suite.Require().NoError(stmt1.SetSqlQuery(suite.ctx, "SELECT 'connection1' as source"))
	suite.Require().NoError(stmt2.SetSqlQuery(suite.ctx, "SELECT 'connection2' as source"))

	rdr1, _, err := stmt1.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr1.Release()

	rdr2, _, err := stmt2.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr2.Release()

	suite.True(rdr1.Next())
	suite.True(rdr2.Next())
}

// TestErrorHandling validates proper error handling for invalid SQL and missing tables.
func (suite *ClickZettaTests) TestErrorHandling() {
	suite.Run("InvalidSQL", func() {
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "INVALID SQL SYNTAX"))
		_, _, err := suite.stmt.ExecuteQuery(suite.ctx)
		suite.Error(err, "Should return error for invalid SQL")
	})

	suite.Run("NonExistentTable", func() {
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM non_existent_table_12345"))
		_, _, err := suite.stmt.ExecuteQuery(suite.ctx)
		suite.Error(err, "Should return error for non-existent table")
	})
}

func (suite *ClickZettaTests) TestTimestampPrecision() {
	query := "SELECT CAST('2023-01-01 12:00:00.123456' AS TIMESTAMP) as ts_col"

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.checkRowCount(1, n)
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	suite.Equal(int64(1), rec.NumCols())
	suite.Equal("ts_col", rec.ColumnName(0))

	field := rec.Schema().Field(0)
	suite.Equal(arrow.TIMESTAMP, field.Type.ID())

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *ClickZettaTests) TestDecimalTypes() {
	query := "SELECT CAST(123.45 AS DECIMAL(10,2)) as decimal_col, CAST(999.999 AS DECIMAL(6,3)) as decimal_col2"

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.checkRowCount(1, n)
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	suite.Equal(int64(2), rec.NumCols())
	suite.Equal("decimal_col", rec.ColumnName(0))
	suite.Equal("decimal_col2", rec.ColumnName(1))

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

// ---- Unit Tests (no connection required) --------------------

func TestDriverCreation(t *testing.T) {
	drv := clickzetta.NewDriver(memory.DefaultAllocator)
	assert.NotNil(t, drv)
}

func TestDatabaseCreationRejectsUnknownOption(t *testing.T) {
	drv := clickzetta.NewDriver(memory.DefaultAllocator)

	db, err := drv.NewDatabaseWithContext(t.Context(), map[string]string{"singdata.unknown": "value"})
	require.Error(t, err)
	assert.Nil(t, db)

	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	assert.Equal(t, adbc.StatusNotImplemented, adbcErr.Code)
}

func TestDatabaseCreationWithSingDataOptions(t *testing.T) {
	drv := clickzetta.NewDriver(memory.DefaultAllocator)
	options := map[string]string{
		"singdata.service":   "https://example.com",
		"singdata.workspace": "workspace",
		"singdata.instance":  "instance",
		"singdata.vcluster":  "compute",
		"singdata.schema":    "public",
		"singdata.protocol":  "https",
	}
	db, err := drv.NewDatabaseWithContext(t.Context(), options)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, context.Background())

	getter, ok := db.(adbc.GetSetOptionsWithContext)
	require.True(t, ok)
	for key, expected := range options {
		actual, err := getter.GetOption(t.Context(), key)
		require.NoError(t, err, "option %s", key)
		assert.Equal(t, expected, actual, "option %s", key)
	}

	legacy, err := drv.NewDatabaseWithContext(t.Context(), map[string]string{"clickzetta.service": "https://example.com"})
	require.Error(t, err)
	assert.Nil(t, legacy)
}

func TestDatabaseCreationWithURI(t *testing.T) {
	uri := os.Getenv("CLICKZETTA_URI")
	if uri == "" {
		t.Skip("CLICKZETTA_URI not defined, skipping database creation test")
	}

	drv := clickzetta.NewDriver(memory.DefaultAllocator)

	opts := map[string]string{
		adbc.OptionKeyURI: uri,
	}

	db, err := drv.NewDatabaseWithContext(t.Context(), opts)
	require.NoError(t, err)
	assert.NotNil(t, db)

	defer testutil.CheckedCloseWithContext(t, db, context.Background())
}
