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

//go:build integration

package clickzetta

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// Integration tests require the following environment variables:
// - CLICKZETTA_SERVICE
// - CLICKZETTA_WORKSPACE
// - CLICKZETTA_INSTANCE
// - CLICKZETTA_VCLUSTER
// - CLICKZETTA_USERNAME
// - CLICKZETTA_PASSWORD
// - CLICKZETTA_SCHEMA (optional, defaults to "public")
// - CLICKZETTA_SECONDARY_SCHEMA (optional, a second existing schema; enables the
//   current-namespace setter tests)
// - CLICKZETTA_SECONDARY_CATALOG (optional, a second existing catalog)

func getTestConfig() map[string]string {
	config := map[string]string{
		OptionService:        os.Getenv("CLICKZETTA_SERVICE"),
		OptionWorkspace:      os.Getenv("CLICKZETTA_WORKSPACE"),
		OptionInstance:       os.Getenv("CLICKZETTA_INSTANCE"),
		OptionVirtualCluster: os.Getenv("CLICKZETTA_VCLUSTER"),
		OptionUsername:       os.Getenv("CLICKZETTA_USERNAME"),
		OptionPassword:       os.Getenv("CLICKZETTA_PASSWORD"),
		OptionSchema:         os.Getenv("CLICKZETTA_SCHEMA"),
	}

	return config
}

func skipIfNoConfig(t *testing.T) {
	if os.Getenv("CLICKZETTA_SERVICE") == "" {
		t.Skip("Skipping integration test: CLICKZETTA_SERVICE not set")
	}
}

// skipIfNoSecondarySchema gates the current-namespace setter tests, which need a
// second existing schema to switch to. The validation suite's
// connection_set_current_schema capability needs the same configuration before
// it can be enabled.
func skipIfNoSecondarySchema(t *testing.T) string {
	t.Helper()
	skipIfNoConfig(t)
	schema := os.Getenv("CLICKZETTA_SECONDARY_SCHEMA")
	if schema == "" {
		t.Skip("Skipping integration test: CLICKZETTA_SECONDARY_SCHEMA not set")
	}
	return schema
}

func skipIfNoSecondaryCatalog(t *testing.T) string {
	t.Helper()
	skipIfNoConfig(t)
	catalog := os.Getenv("CLICKZETTA_SECONDARY_CATALOG")
	if catalog == "" {
		t.Skip("Skipping integration test: CLICKZETTA_SECONDARY_CATALOG not set")
	}
	return catalog
}

func TestIntegration_Connection(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())
}

func TestIntegration_SimpleQuery(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	stmt, err := conn.NewStatement(t.Context())
	require.NoError(t, err)
	defer stmt.Close(t.Context())

	err = stmt.SetSqlQuery(t.Context(), "SELECT 1 as num")
	require.NoError(t, err)

	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()

	hasNext := reader.Next()
	require.True(t, hasNext)

	record := reader.RecordBatch()
	require.Equal(t, int64(1), record.NumRows())
}

func TestIntegration_GetSchemas(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	// Query current schema via SQL
	stmt, err := conn.NewStatement(t.Context())
	require.NoError(t, err)
	defer stmt.Close(t.Context())

	err = stmt.SetSqlQuery(t.Context(), "SELECT current_schema()")
	require.NoError(t, err)

	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()

	hasNext := reader.Next()
	require.True(t, hasNext)

	record := reader.RecordBatch()
	require.Equal(t, int64(1), record.NumRows())
}

func TestIntegration_ExecuteQueryIngestThenReuseStatement(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)

	driver := NewDriver(allocator)
	database, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer database.Close(t.Context())

	connection, err := database.Open(ctx)
	require.NoError(t, err)
	defer connection.Close(t.Context())

	tableName := fmt.Sprintf("adbc_statement_reuse_%d", time.Now().UnixNano())
	defer func() {
		statement, statementErr := connection.NewStatement(t.Context())
		if statementErr != nil {
			return
		}
		defer statement.Close(t.Context())
		if statement.SetSqlQuery(t.Context(), "DROP TABLE IF EXISTS "+quoteIdentifier(tableName)) == nil {
			_, _ = statement.ExecuteUpdate(ctx)
		}
	}()

	statement, err := connection.NewStatement(t.Context())
	require.NoError(t, err)
	defer statement.Close(t.Context())

	builder := array.NewRecordBuilder(allocator, arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil))
	builder.Field(0).(*array.Int64Builder).Append(42)
	record := builder.NewRecordBatch()
	builder.Release()
	defer record.Release()

	require.NoError(t, statement.SetOption(t.Context(), adbc.OptionKeyIngestTargetTable, tableName))
	require.NoError(t, statement.SetOption(t.Context(), adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
	require.NoError(t, statement.Bind(ctx, record))

	ingestReader, _, err := statement.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.NotNil(t, ingestReader)
	ingestReader.Release()

	require.NoError(t, statement.SetSqlQuery(t.Context(), "SELECT COUNT(*) AS row_count FROM "+quoteIdentifier(tableName)))
	reader, _, err := statement.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()
	require.True(t, reader.Next())
	require.EqualValues(t, 1, reader.RecordBatch().Column(0).(*array.Int64).Value(0))

	tableFilter := tableName
	tableObjects, err := connection.GetObjects(ctx, adbc.ObjectDepthTables, nil, nil, &tableFilter, nil, []string{"TABLE"})
	require.NoError(t, err)
	require.True(t, getObjectsContainsTable(t, tableObjects, tableName))
	tableObjects.Release()

	viewObjects, err := connection.GetObjects(ctx, adbc.ObjectDepthTables, nil, nil, &tableFilter, nil, []string{"VIEW"})
	require.NoError(t, err)
	require.False(t, getObjectsContainsTable(t, viewObjects, tableName))
	viewObjects.Release()
}

func getObjectsContainsTable(t *testing.T, reader array.RecordReader, tableName string) bool {
	t.Helper()
	for reader.Next() {
		marshaler, ok := reader.RecordBatch().(json.Marshaler)
		require.True(t, ok)
		data, err := marshaler.MarshalJSON()
		require.NoError(t, err)

		var rows []struct {
			CatalogDBSchemas []struct {
				DBSchemaTables []struct {
					TableName string `json:"table_name"`
				} `json:"db_schema_tables"`
			} `json:"catalog_db_schemas"`
		}
		require.NoError(t, json.Unmarshal(data, &rows))
		for _, row := range rows {
			for _, schema := range row.CatalogDBSchemas {
				for _, table := range schema.DBSchemaTables {
					if table.TableName == tableName {
						return true
					}
				}
			}
		}
	}
	require.NoError(t, reader.Err())
	return false
}

func queryScalarString(t *testing.T, ctx context.Context, connection adbc.ConnectionWithContext, query string) string {
	t.Helper()
	statement, err := connection.NewStatement(t.Context())
	require.NoError(t, err)
	defer statement.Close(t.Context())

	require.NoError(t, statement.SetSqlQuery(t.Context(), query))
	reader, _, err := statement.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()
	require.True(t, reader.Next())
	require.NoError(t, reader.Err())
	record := reader.RecordBatch()
	require.EqualValues(t, 1, record.NumRows())
	require.EqualValues(t, 1, record.NumCols())
	require.False(t, record.Column(0).IsNull(0))
	return record.Column(0).ValueStr(0)
}

func TestIntegration_SetCurrentDbSchema(t *testing.T) {
	secondary := skipIfNoSecondarySchema(t)

	ctx := context.Background()
	driver := NewDriver(memory.NewGoAllocator())
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	options, ok := conn.(adbc.GetSetOptionsWithContext)
	require.True(t, ok, "connection does not expose ADBC option access")

	original, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentDbSchema)
	require.NoError(t, err)
	require.NotEqual(t, original, secondary, "CLICKZETTA_SECONDARY_SCHEMA must differ from CLICKZETTA_SCHEMA")

	require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentDbSchema, secondary))
	defer func() {
		require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentDbSchema, original))
	}()
	actual, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentDbSchema)
	require.NoError(t, err)
	require.Equal(t, secondary, actual)
	require.Equal(t, secondary, queryScalarString(t, ctx, conn, "SELECT current_schema()"))
}

func TestIntegration_ConnectionsHaveIndependentNamespaceState(t *testing.T) {
	secondary := skipIfNoSecondarySchema(t)

	ctx := context.Background()
	driver := NewDriver(memory.NewGoAllocator())
	database, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer database.Close(t.Context())

	first, err := database.Open(ctx)
	require.NoError(t, err)
	firstClosed := false
	defer func() {
		if !firstClosed {
			require.NoError(t, first.Close(t.Context()))
		}
	}()
	second, err := database.Open(ctx)
	require.NoError(t, err)
	defer second.Close(t.Context())

	firstOptions := first.(adbc.GetSetOptionsWithContext)
	secondOptions := second.(adbc.GetSetOptionsWithContext)
	secondSchema, err := secondOptions.GetOption(t.Context(), adbc.OptionKeyCurrentDbSchema)
	require.NoError(t, err)
	require.NotEqual(t, secondSchema, secondary, "CLICKZETTA_SECONDARY_SCHEMA must differ from CLICKZETTA_SCHEMA")

	require.NoError(t, firstOptions.SetOption(t.Context(), adbc.OptionKeyCurrentDbSchema, secondary))
	require.Equal(t, secondary, queryScalarString(t, ctx, first, "SELECT current_schema()"))
	require.Equal(t, secondSchema, queryScalarString(t, ctx, second, "SELECT current_schema()"))

	require.NoError(t, first.Close(t.Context()))
	firstClosed = true
	require.Equal(t, secondSchema, queryScalarString(t, ctx, second, "SELECT current_schema()"))
}

func TestIntegration_SetCurrentDbSchemaRejectsEmpty(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	driver := NewDriver(memory.NewGoAllocator())
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	options, ok := conn.(adbc.GetSetOptionsWithContext)
	require.True(t, ok, "connection does not expose ADBC option access")
	require.Error(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentDbSchema, ""))
}

func TestIntegration_CurrentNamespaceOptionsRoundTrip(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	driver := NewDriver(memory.NewGoAllocator())
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	options, ok := conn.(adbc.GetSetOptionsWithContext)
	require.True(t, ok, "connection does not expose ADBC option access")

	schema, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentDbSchema)
	require.NoError(t, err)
	require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentDbSchema, schema))
	require.Equal(t, schema, queryScalarString(t, ctx, conn, "SELECT current_schema()"))

	catalog, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentCatalog)
	require.NoError(t, err)
	require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentCatalog, catalog))
	require.Equal(t, catalog, queryScalarString(t, ctx, conn, "SELECT current_workspace()"))
}

func TestIntegration_SetCurrentCatalog(t *testing.T) {
	secondary := skipIfNoSecondaryCatalog(t)

	ctx := context.Background()
	driver := NewDriver(memory.NewGoAllocator())
	db, err := driver.NewDatabaseWithContext(t.Context(), getTestConfig())
	require.NoError(t, err)
	defer db.Close(t.Context())

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close(t.Context())

	options, ok := conn.(adbc.GetSetOptionsWithContext)
	require.True(t, ok, "connection does not expose ADBC option access")

	original, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentCatalog)
	require.NoError(t, err)
	require.NotEqual(t, original, secondary, "CLICKZETTA_SECONDARY_CATALOG must differ from CLICKZETTA_WORKSPACE")

	require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentCatalog, secondary))
	defer func() {
		require.NoError(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentCatalog, original))
	}()
	actual, err := options.GetOption(t.Context(), adbc.OptionKeyCurrentCatalog)
	require.NoError(t, err)
	require.Equal(t, secondary, actual)
	require.Equal(t, secondary, queryScalarString(t, ctx, conn, "SELECT current_workspace()"))
	require.Error(t, options.SetOption(t.Context(), adbc.OptionKeyCurrentCatalog, ""))
}
