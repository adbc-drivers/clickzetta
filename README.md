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

# ADBC Driver for SingData

This repository contains an [ADBC driver](https://arrow.apache.org/adbc/) for the [SingData lakehouse](https://www.singdata.com/).

## Installation

Pre-packaged builds of the driver will be available for various platforms
from the [Columnar](https://columnar.tech) CDN once released. They can be
installed by any tool that supports [ADBC](https://arrow.apache.org/adbc/)
Driver Manifests, such as [dbc](https://columnar.tech/dbc):

```sh
dbc install --pre singdata
```

To use the driver from Go directly:

```bash
go get github.com/adbc-drivers/clickzetta/go
```

See [Building](#building) if you would rather build the driver yourself.

## Usage

See the [driver documentation](go/docs/clickzetta.md) for connection options
and the [Go README](go/README.md) for a Go example.

## Building

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

Security issues must follow the [Security
Policy](https://github.com/adbc-drivers/clickzetta?tab=security-ov-file#readme).

## License

Apache License 2.0. See [LICENSE.txt](LICENSE.txt) for details.
