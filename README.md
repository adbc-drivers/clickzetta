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

# ADBC Drivers for ClickZetta

This repository contains [ADBC drivers](https://arrow.apache.org/adbc/) for
[ClickZetta Lakehouse](https://www.clickzetta.com/), implemented in different languages.

## Installation

### Go

```bash
go get github.com/adbc-drivers/clickzetta/go
```

See [Building](#building) if you would rather build the drivers yourself.

## Usage

See language-specific documentation:

- [Go](go/README.md)

## Building

```bash
cd go
go build ./...
```

For more details, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache License 2.0. See [LICENSE.txt](LICENSE.txt) for details.