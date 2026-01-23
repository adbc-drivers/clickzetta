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
	"os"
	"testing"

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
// - CLICKZETTA_SCHEMA (optional, defaults to "default")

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

func TestIntegration_Connection(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabase(getTestConfig())
	require.NoError(t, err)
	defer db.Close()

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close()
}

func TestIntegration_SimpleQuery(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabase(getTestConfig())
	require.NoError(t, err)
	defer db.Close()

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close()

	stmt, err := conn.NewStatement()
	require.NoError(t, err)
	defer stmt.Close()

	err = stmt.SetSqlQuery("SELECT 1 as num")
	require.NoError(t, err)

	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()

	hasNext := reader.Next()
	require.True(t, hasNext)

	record := reader.Record()
	require.Equal(t, int64(1), record.NumRows())
}

func TestIntegration_GetSchemas(t *testing.T) {
	skipIfNoConfig(t)

	ctx := context.Background()
	alloc := memory.NewGoAllocator()

	driver := NewDriver(alloc)
	db, err := driver.NewDatabase(getTestConfig())
	require.NoError(t, err)
	defer db.Close()

	conn, err := db.Open(ctx)
	require.NoError(t, err)
	defer conn.Close()

	// Query current schema via SQL
	stmt, err := conn.NewStatement()
	require.NoError(t, err)
	defer stmt.Close()

	err = stmt.SetSqlQuery("SELECT current_schema()")
	require.NoError(t, err)

	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()

	hasNext := reader.Next()
	require.True(t, hasNext)

	record := reader.Record()
	require.Equal(t, int64(1), record.NumRows())
}
