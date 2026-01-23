# ClickZetta ADBC Driver for Go

This is an ADBC (Arrow Database Connectivity) driver for ClickZetta Lakehouse, built using the [goclickzetta](https://github.com/clickzetta/goclickzetta) driver.

## Installation

```bash
go get github.com/adbc-drivers/clickzetta/go/clickzetta
```

## Usage

### Basic Usage with ADBC

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/adbc-drivers/clickzetta/go/clickzetta"
    "github.com/apache/arrow-go/v18/arrow/memory"
)

func main() {
    ctx := context.Background()
    alloc := memory.NewGoAllocator()

    // Create driver
    driver := clickzetta.NewDriver(alloc)

    // Create database with connection options
    db, err := driver.NewDatabase(map[string]string{
        clickzetta.OptionService:   "your-service",
        clickzetta.OptionWorkspace: "your-workspace",
        clickzetta.OptionInstance:  "your-instance",
        clickzetta.OptionVCluster:  "your-vcluster",
        clickzetta.OptionUsername:  "your-username",
        clickzetta.OptionPassword:  "your-password",
        clickzetta.OptionSchema:    "your-schema",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Open connection
    conn, err := db.Open(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer conn.Close()

    // Create statement
    stmt, err := conn.NewStatement()
    if err != nil {
        log.Fatal(err)
    }
    defer stmt.Close()

    // Execute query
    if err := stmt.SetSqlQuery("SELECT * FROM my_table LIMIT 10"); err != nil {
        log.Fatal(err)
    }

    reader, _, err := stmt.ExecuteQuery(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer reader.Release()

    // Process results
    for reader.Next() {
        record := reader.Record()
        fmt.Printf("Got %d rows\n", record.NumRows())
    }
}
```

### Using with database/sql

```go
package main

import (
    "database/sql"
    "log"

    "github.com/adbc-drivers/clickzetta/go/clickzetta"
    "github.com/apache/arrow-adbc/go/adbc/sqldriver"
    "github.com/apache/arrow-go/v18/arrow/memory"
)

func init() {
    // Register the driver
    sql.Register("clickzetta-adbc", sqldriver.Driver{
        Driver: clickzetta.NewDriver(memory.NewGoAllocator()),
    })
}

func main() {
    // Connect using DSN
    db, err := sql.Open("clickzetta-adbc", 
        "service=your-service&workspace=your-workspace&instance=your-instance&vcluster=your-vcluster&username=your-user&password=your-password")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    rows, err := db.Query("SELECT * FROM my_table LIMIT 10")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()

    // Process rows...
}
```

## Connection Options

| Option | Description | Required |
|--------|-------------|----------|
| `clickzetta.service` | ClickZetta service endpoint | Yes |
| `clickzetta.workspace` | Workspace name | Yes |
| `clickzetta.instance` | Instance name | Yes |
| `clickzetta.vcluster` | Virtual cluster name | Yes |
| `clickzetta.username` | Username for authentication | Yes |
| `clickzetta.password` | Password for authentication | Yes |
| `clickzetta.schema` | Default schema (default: "default") | No |
| `clickzetta.query.timeout` | Query timeout (e.g., "30s", "5m") | No |

## Supported Data Types

| Arrow Type | ClickZetta Type |
|------------|-----------------|
| BOOL | BOOLEAN |
| INT8 | TINYINT |
| INT16 | SMALLINT |
| INT32 | INT |
| INT64 | BIGINT |
| FLOAT32 | FLOAT |
| FLOAT64 | DOUBLE |
| STRING | STRING |
| BINARY | BINARY |
| DATE32/DATE64 | DATE |
| TIMESTAMP | TIMESTAMP |
| DECIMAL128 | DECIMAL |

## Running Tests

### Unit Tests

```bash
go test -v ./...
```

Note: Due to the protobuf conflict mentioned above, unit tests may panic. Use integration tests for validation.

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
├── driver.go           # Driver entry point
├── database.go         # Database/connection pool management
├── connection.go       # Connection implementation
├── statement.go        # Statement execution
├── docs/
│   └── clickzetta.md   # Driver documentation
└── validation/
    ├── queries/        # Test query cases
    └── tests/          # Python validation tests
```

## License

Apache License 2.0
