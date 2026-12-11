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

# Changelog

All notable changes are documented in this file. The project follows Semantic
Versioning, and Go releases use tags in the form `go/vMAJOR.MINOR.PATCH`.

## [0.1.0-alpha.5] - 2026-12-11

### Breaking Changes

- Use `singdata.*` instead of `clickzetta.*` for driver-specific connection
  options. The Go module path, `username`, `password`, and `uri` are unchanged.

### Changed

- Use SingData consistently in driver metadata, documentation, and `NOTICE.txt`.

## [0.1.0-alpha.4] - 2026-12-10

### Breaking Changes

- Install new preview packages with `dbc install --pre singdata` and load them
  as `singdata` in ADBC clients. The driver is displayed as SingData. The Go
  module path and `clickzetta.*` connection options remain unchanged.

## [0.1.0-alpha.3] - 2026-12-09

### Security

- Build release packages with Go 1.27.5 to pick up the latest Go security fixes.

## [0.1.0-alpha.2] - 2026-12-09

### Changed

- Raise the minimum Go version to 1.27.4 so CI and release builds use the
  latest Go 1.27 patch release, including security fixes.

## [0.1.0-alpha.1] - 2026-12-07

### Added

- Go ADBC driver for ClickZetta.
- Native ADBC shared-library builds for Linux, macOS, and Windows.
- Go integration tests and the upstream ADBC driver validation suite.
- `GetTableSchema`, reporting the Arrow types `SELECT *` returns for the table.
- Bulk ingestion and parameter binding for Decimal32/64/128/256,
  dictionary-encoded columns, and all-null (Arrow `Null`) columns.
- String literals written for binding and ingestion follow the connection's
  `cz.sql.string.literal.escape.mode` parameter (`backslash`, `quote`, or
  `quote_backslash`); an unknown value fails `Database.Open`.
- Release builds report the tag version as `InfoDriverVersion`.

### Changed

- Upgrade `goclickzetta` SDK to v0.0.23, which adds PAT (personal access token)
  authentication support.
- New driver option `clickzetta.pat`: when set, the driver authenticates using
  the token instead of `username` + `password`. Both methods are still
  supported; `clickzetta.pat` is write-only (cannot be read back via
  `GetOption`) so the token does not appear in logs.
- Driver-specific options drop the `adbc.` prefix, following the ADBC Driver
  Foundry style guide: `clickzetta.service`, `clickzetta.workspace`,
  `clickzetta.instance`, `clickzetta.vcluster`, `clickzetta.schema` and
  `clickzetta.protocol`.
- Each `Database.Open` creates an independent connection, so current
  catalog/schema changes no longer leak between connections.
- `GetOption` no longer exposes credentials: the password option returns
  `NotFound` and the URI option omits the password.
- DML statements are no longer retried automatically; duplicate-job retries
  apply only to metadata queries.
- A bound `RecordBatch` survives execution and can be executed again; a query
  with `?` placeholders and no bound data now fails with `InvalidState`.
- Bulk ingestion splits a batch into INSERT statements of at most 4 MiB, below
  the server's 5 MB statement limit, and renders every value before sending
  any statement, so an unwritable value no longer inserts part of a batch.
- Upgraded `goclickzetta` from v0.0.13 to v0.0.22.
- Upgraded to `arrow-adbc` v1.13.0, `arrow-go` v18.9.0 and the matching
  `driverbase-go`, which raises the minimum Go version to 1.26.9.
- `NewDriver` returns `driverbase.DriverWithContext`; every database,
  connection and statement method takes a `context.Context`. The
  `database/sql` adapter (`sqldriver`) still requires the context-free
  `adbc.Driver` and no longer works with this driver.

### Fixed

- Bulk ingestion with `mode="create"` accepts dictionary-encoded columns and
  creates them with the dictionary's value type.
- `GetObjects` honors the `tableTypes` filter and reports correct column
  ordinals for partition columns and filtered columns.
- Placeholders inside comments and quoted literals are no longer bound.
- A query whose context is cancelled or times out is also cancelled on the
  server instead of being left running.
- Timestamps with a time zone keep their instant; non-finite floats, decimal
  precision above 38, and negative decimal scale are rejected before any DDL.
- Unknown statement options report `NotFound`; creating an existing table
  and appending mismatched columns report `AlreadyExists`.

[0.1.0-alpha.5]: https://github.com/adbc-drivers/singdata/releases/tag/go%2Fv0.1.0-alpha.5
[0.1.0-alpha.4]: https://github.com/adbc-drivers/singdata/releases/tag/go%2Fv0.1.0-alpha.4
[0.1.0-alpha.3]: https://github.com/adbc-drivers/clickzetta/releases/tag/go%2Fv0.1.0-alpha.3
[0.1.0-alpha.2]: https://github.com/adbc-drivers/clickzetta/releases/tag/go%2Fv0.1.0-alpha.2
[0.1.0-alpha.1]: https://github.com/adbc-drivers/clickzetta/releases/tag/go%2Fv0.1.0-alpha.1
