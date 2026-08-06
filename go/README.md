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
    db, err := driver.NewDatabase(map[string]string{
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

    clickzetta "github.com/adbc-drivers/clickzetta/go"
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
        "your-user:your-password@https(your-service)/your-schema?virtualCluster=your-vcluster&workspace=your-workspace&instance=your-instance")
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
| `adbc.clickzetta.service` | ClickZetta service endpoint | Yes |
| `adbc.clickzetta.workspace` | Workspace name | Yes |
| `adbc.clickzetta.instance` | Instance name | Yes |
| `adbc.clickzetta.vcluster` | Virtual cluster name | Yes |
| `username` | Username for authentication | Yes |
| `password` | Password for authentication | Yes |
| `adbc.clickzetta.schema` | Default schema | No |
| `adbc.clickzetta.protocol` | Service protocol override | No |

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
├── driver.go           # Driver entry point
├── database.go         # Database/connection pool management
├── connection.go       # Connection implementation
├── statement.go        # Statement execution
├── docs/
│   └── clickzetta.md   # Driver documentation
└── validation/
    ├── pixi.toml       # Validation environment
    └── tests/          # Python validation tests
```

## License

Apache License 2.0
