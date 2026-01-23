# How to Contribute

All contributors are expected to follow the [Code of
Conduct](https://github.com/adbc-drivers/driverbase-go?tab=coc-ov-file#readme).

## Reporting Issues and Making Feature Requests

Please file issues and feature requests on the GitHub issue tracker:
https://github.com/adbc-drivers/clickzetta/issues

Potential security vulnerabilities should be reported to
[security@adbc-drivers.org](mailto:security@adbc-drivers.org) instead.  See
the [Security
Policy](https://github.com/adbc-drivers/clickzetta?tab=security-ov-file#readme).

## Build and Test

You will need the latest release of [Go](https://go.dev/).

You can build and run tests using the standard Go commands from one of the
project subdirectories (`driverbase/`, `testutil/`, or `validation/`):

```shell
go build ./...
go test ./...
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
  component should be either `driverbase`, `testutil`, or `validation` (in
  general: it should be a directory path relative to the repo root,
  e.g. `driverbase/arrowext` is also valid).  Example titles:

  - `feat(go): implement record reader framework`
  - `chore: update stretchr/testify dependency`
  - `fix!(go): fix execute query`

  Ensure that breaking changes are appropriately flagged with a `!` as seen
  above.
- Make sure the bottom of the description has `Closes #NNN`, `Fixes #NNN`, or
  similar, so that the issue will be linked to your pull request.