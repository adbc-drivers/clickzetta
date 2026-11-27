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

# How to Contribute

All contributors are expected to follow the [Code of
Conduct](https://github.com/adbc-drivers/clickzetta?tab=coc-ov-file#readme).

## Reporting Issues and Making Feature Requests

Please file issues and feature requests on the GitHub issue tracker:
https://github.com/adbc-drivers/clickzetta/issues

Potential security vulnerabilities should be reported to
[security@adbc-drivers.org](mailto:security@adbc-drivers.org) instead. See
the [Security
Policy](https://github.com/adbc-drivers/clickzetta?tab=security-ov-file#readme).

## Build and Test

You will need the latest release of [Go](https://go.dev/).

You can build and run tests using the standard Go commands from the `go/`
subdirectory:

```shell
cd go
go build ./...
go test ./...
```

Integration tests require a ClickZetta instance and access credentials set via
environment variables (see `go/README.md`):

```shell
export CLICKZETTA_SERVICE="https://api.clickzetta.com"
export CLICKZETTA_WORKSPACE="your-workspace"
export CLICKZETTA_INSTANCE="your-instance"
export CLICKZETTA_VCLUSTER="your-vcluster"
export CLICKZETTA_USERNAME="your-username"
export CLICKZETTA_PASSWORD="your-password"
export CLICKZETTA_SCHEMA="public"

go test -tags=integration ./...
```

Build the shared library with [pixi](https://pixi.sh/). This uses the same
`adbc-make` tooling as CI and writes `build/libadbc_driver_clickzetta.{so,dylib,dll}`:

```shell
cd go
pixi run make
```

Then run the ADBC driver validation suite against it, using the same
environment variables as the integration tests, and generate the driver
documentation from the results:

```shell
pixi run validate
pixi run gendocs --output generated/
```

The CI workflows under `.github/workflows/` and `go/pixi.toml` are generated
from `.github/workflows/generate.toml`. Edit that file and regenerate instead
of editing the generated files:

```shell
uvx --from git+https://github.com/adbc-drivers/dev adbc-gen-workflow generate $(pwd)
```

Code style, linting, and other static checks are enforced via
[pre-commit](https://pre-commit.com/).  Install pre-commit, then check your
code:

```shell
pre-commit run --all-files
```

## Opening a Pull Request

Before opening a pull request:

- Review your changes and make sure no stray files, etc. are included.
- Ensure the Apache license header is at the top of all files.
- Check if there is an existing issue.  If not, please file one, unless the
  change is trivial.
- Assign the issue to yourself by commenting just the word `take`.
- Run the static checks by installing [pre-commit](https://pre-commit.com/),
  then running `pre-commit run --all-files` from inside the repository.  Make
  sure all your changes are staged/committed (unstaged changes will be
  ignored).

When writing the pull request description:

- Commit messages will be ignored.  We squash-merge all pull requests.
- Ensure the title follows [Conventional
  Commits](https://www.conventionalcommits.org/en/v1.0.0/) format.  The
  component should be `go` for driver code, or a more specific path like
  `go/validation` for changes scoped to a subdirectory. Chores that cross
  component boundaries can omit the component. Example titles:

  - `feat(go): implement GetTableSchema`
  - `chore: update pre-commit hooks`
  - `fix!(go): change GetOption password behavior`

  Ensure that breaking changes are appropriately flagged with a `!` as seen
  above.
- Make sure the bottom of the description has `Closes #NNN`, `Fixes #NNN`, or
  similar, so that the issue will be linked to your pull request.
