---
# Copyright (c) 2025 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
{}
---

{{ cross_reference|safe }}
# ClickZetta Driver {{ version }}

{{ heading|safe }}

This driver provides access to [ClickZetta][clickzetta], a cloud-native
lakehouse platform for data analytics.

## Installation

The ClickZetta driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install clickzetta
```

## Connecting

To connect, configure the connection options below to match your environment and run the following:

```python
from adbc_driver_manager import dbapi

conn = dbapi.connect(
  driver="clickzetta",
  db_kwargs = {
    "clickzetta.service": "your-service-endpoint",
    "clickzetta.workspace": "your-workspace",
    "clickzetta.instance": "your-instance",
    "clickzetta.vcluster": "your-vcluster",
    "clickzetta.username": "your-username",
    "clickzetta.password": "your-password",
    "clickzetta.schema": "default"
  }
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.

### Connection Options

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

### Connection String Format

ClickZetta supports a DSN-style connection string:

```
service=<service>&workspace=<workspace>&instance=<instance>&vcluster=<vcluster>&username=<user>&password=<password>&schema=<schema>
```

Components:
- `service`: (required) ClickZetta service endpoint
- `workspace`: (required) Workspace name
- `instance`: (required) Instance name
- `vcluster`: (required) Virtual cluster name
- `username`: (required) Username for authentication
- `password`: (required) Password for authentication
- `schema`: (optional) Default schema, defaults to "default"

:::{note}
Reserved characters in connection string values must be URL-encoded. For example, `@` becomes `%40`.
:::

Examples:

- `service=api.clickzetta.com&workspace=myworkspace&instance=prod&vcluster=default&username=admin&password=secret123`
- `service=api.clickzetta.com&workspace=myworkspace&instance=prod&vcluster=default&username=admin&password=secret123&schema=analytics`

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

## Compatibility

{{ compatibility_info|safe }}

{{ footnotes|safe }}

[clickzetta]: https://www.clickzetta.com
