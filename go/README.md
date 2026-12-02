<!--
  Copyright (c) 2025 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# ClickZetta ADBC Driver for Go

This is an ADBC (Arrow Database Connectivity) driver for ClickZetta Lakehouse, built using the [goclickzetta](https://github.com/clickzetta/goclickzetta) driver.

## Installation

```bash
go get github.com/adbc-drivers/clickzetta/go
```

## Usage

### Basic Usage with ADBC

```go
package main

import (
    "context"
    "fmt"
    "log"

    clickzetta "github.com/adbc-drivers/clickzetta/go"
    "github.com/apache/arrow-go/v18/arrow/memory"
)

func main() {
    ctx := context.Background()
    alloc := memory.NewGoAllocator()

    // Create driver
    driver := clickzetta.NewDriver(alloc)

    // Create database with connection options
    db, err := driver.NewDatabaseWithContext(ctx, map[string]string{
        clickzetta.OptionService:   "your-service",
        clickzetta.OptionWorkspace: "your-workspace",
        clickzetta.OptionInstance:  "your-instance",
        clickzetta.OptionVirtualCluster: "your-vcluster",
        clickzetta.OptionUsername:  "your-username",
        clickzetta.OptionPassword:  "your-password",
        clickzetta.OptionSchema:    "your-schema",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close(ctx)

    // Open connection
    conn, err := db.Open(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer conn.Close(ctx)

    // Create statement
    stmt, err := conn.NewStatement(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer stmt.Close(ctx)

    // Execute query
    if err := stmt.SetSqlQuery(ctx, "SELECT * FROM my_table LIMIT 10"); err != nil {
        log.Fatal(err)
    }

    reader, _, err := stmt.ExecuteQuery(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer reader.Release()

    // Process results
    for reader.Next() {
        record := reader.RecordBatch()
        fmt.Printf("Got %d rows\n", record.NumRows())
    }
}
```

## Connection Options

| Option | Description | Required |
|--------|-------------|----------|
| `clickzetta.service` | ClickZetta service endpoint | Yes |
| `clickzetta.workspace` | Workspace name | Yes |
| `clickzetta.instance` | Instance name | Yes |
| `clickzetta.vcluster` | Virtual cluster name | Yes |
| `username` | Username for authentication | Yes |
| `password` | Password for authentication | Yes |
| `clickzetta.schema` | Default schema | No |
| `clickzetta.protocol` | Service protocol override | No |
| `clickzetta.pat` | Personal access token (alternative to username/password) | No |

## Supported Data Types

| Arrow Type | ClickZetta Type |
|------------|-----------------|
| BOOL | BOOLEAN |
| INT8 | TINYINT |
| INT16 | SMALLINT |
| INT32, UINT8, UINT16 | INT |
| INT64, UINT32 | BIGINT |
| UINT64 | DECIMAL(20, 0) |
| FLOAT16, FLOAT32 | FLOAT |
| FLOAT64 | DOUBLE |
| STRING, LARGE_STRING, STRING_VIEW | STRING |
| BINARY, LARGE_BINARY, FIXED_SIZE_BINARY, BINARY_VIEW | BINARY |
| DATE32/DATE64 | DATE |
| TIMESTAMP without timezone | TIMESTAMP_NTZ |
| TIMESTAMP with timezone | TIMESTAMP |
| TIME32/TIME64 | STRING (`HH:mm:ss.nnnnnnnnn`) |
| DECIMAL32/64/128/256 (precision ≤ 38) | DECIMAL(p, s) |

Arrow decimals wider than ClickZetta's `DECIMAL(38)` limit are rejected before any
DDL runs, so a bulk ingestion fails up front instead of creating a table it cannot
populate. Non-finite floats (`NaN`, `±Inf`) are rejected for the same reason.

ClickZetta does not currently expose a native SQL `TIME` type. During binding and
bulk ingestion, Arrow `TIME32` and `TIME64` values are therefore stored as
nanosecond-normalized strings so that equivalent values use the same representation
regardless of the Arrow source unit.

`GetTableSchema` reports the same Arrow types a `SELECT *` of the table returns, so
callers can size result buffers before running a query. Note that ClickZetta only
reports precise numeric types for a table that has data; an empty table's `SELECT *`
widens integers, floats and decimals to strings, and `GetTableSchema` follows the
populated-table types rather than that degradation.

## Password Handling

`GetOption(adbc.OptionKeyURI)` returns the connection URI with the password
omitted, and `GetOption(adbc.OptionKeyPassword)` returns `StatusNotFound`. Neither
value is safe to feed back to `NewDatabase`; set the password separately.

## Running Tests

### Unit Tests

```bash
go test -v -race -short ./...
```

### Integration Tests

Set the required environment variables:

```bash
export CLICKZETTA_SERVICE="your-service"
export CLICKZETTA_WORKSPACE="your-workspace"
export CLICKZETTA_INSTANCE="your-instance"
export CLICKZETTA_VCLUSTER="your-vcluster"
export CLICKZETTA_USERNAME="your-username"
export CLICKZETTA_PASSWORD="your-password"
export CLICKZETTA_SCHEMA="your-schema"
```

Run integration tests:

```bash
go test -v -tags=integration ./...
```

### Validation Suite

See [validation/README.md](validation/README.md) for instructions on running the validation suite.

## Project Structure

```
clickzetta/go/
├── driver.go           # Driver constructor, options and driver info
├── database.go         # Database options and connection creation
├── connection.go       # Connection implementation and catalog/schema switching
├── statement.go        # Statement lifecycle and query/ingest/bind modes
├── binding.go          # Parameter binding and placeholder replacement
├── ingest.go           # Bulk ingestion (CREATE + INSERT)
├── metadata.go         # GetObjects, GetTableSchema, catalog introspection
├── query.go            # Query execution and server-side cancellation
├── record_reader.go    # RecordReader for streaming query results
├── pkg/                # Generated C shared library entry point (AdbcDriverInit)
├── ci/                 # Package smoke test run by CI
├── docs/
│   └── clickzetta.md   # Driver documentation template for adbc-drivers.org
├── adbc-make.toml      # Shared library build configuration (adbc-make)
├── manifest.toml       # Driver package manifest
├── license.tpl         # Third-party license template for packages
├── pixi.toml           # Generated pixi tasks (make, validate, gendocs)
└── validation/
    ├── queries/        # ClickZetta-specific query overrides
    └── tests/          # Upstream ADBC driver validation suite
```

## License

Apache License 2.0
