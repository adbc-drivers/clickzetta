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

# Releasing

1. Update `CHANGELOG.md` and move the intended changes into a versioned section.
2. Run `go test -race -short ./...`, `go vet ./...`, and `go mod tidy -diff`
   from the `go` directory.
3. Run `pixi run validate` from the `go` directory against a test ClickZetta
   instance.
4. Configure the six required `CLICKZETTA_*` repository secrets and the optional
   `CLICKZETTA_SCHEMA` secret consumed by the release workflow.
5. Push a release-candidate tag such as `go/v0.1.0-rc.1` and verify every
   platform archive can load the exported `AdbcDriverInit` symbol.
6. Push the final tag such as `go/v0.1.0`. The release workflow publishes the
   platform archives, generated release notes, and `SHA256SUMS`.
