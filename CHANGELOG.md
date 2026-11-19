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

## [0.1.0] - 2026-10-27

### Added

- Go ADBC driver for ClickZetta.
- Native ADBC shared-library builds for Linux, macOS, and Windows.
- Go integration tests and the upstream ADBC driver validation suite.
- `GetTableSchema`, reporting the Arrow types `SELECT *` returns for the table.
- Bulk ingestion and parameter binding for Decimal32/64/128/256,
  dictionary-encoded columns, and all-null (Arrow `Null`) columns.

### Changed

- Each `Database.Open` creates an independent connection, so current
  catalog/schema changes no longer leak between connections.
- `GetOption` no longer exposes credentials: the password option returns
  `NotFound` and the URI option omits the password.
- DML statements are no longer retried automatically; duplicate-job retries
  apply only to metadata queries.
- A bound `RecordBatch` survives execution and can be executed again; a query
  with `?` placeholders and no bound data now fails with `InvalidState`.

### Fixed

- `GetObjects` honors the `tableTypes` filter and reports correct column
  ordinals for partition columns and filtered columns.
- Placeholders inside comments and quoted literals are no longer bound.
- Timestamps with a time zone keep their instant; non-finite floats, decimal
  precision above 38, and negative decimal scale are rejected before any DDL.
- Unknown statement options report `NotFound`; creating an existing table
  and appending mismatched columns report `AlreadyExists`.

[0.1.0]: https://github.com/adbc-drivers/clickzetta/releases/tag/go%2Fv0.1.0
