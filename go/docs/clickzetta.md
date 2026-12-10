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
# SingData Driver {{ version }}

{{ heading|safe }}

This driver provides access to [SingData][clickzetta], a cloud-native
lakehouse platform for data analytics.

## Installation

The SingData preview driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install --pre singdata
```

## Connecting

To connect, configure the connection options below to match your environment and run the following:

```python
from adbc_driver_manager import dbapi

conn = dbapi.connect(
    driver="singdata",
    db_kwargs={
        "clickzetta.service": "your-service-endpoint",
        "clickzetta.workspace": "your-workspace",
        "clickzetta.instance": "your-instance",
        "clickzetta.vcluster": "your-vcluster",
        "username": "your-username",
        "password": "your-password",
        "clickzetta.schema": "public",
    },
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
| `username` | Username for authentication | Yes |
| `password` | Password for authentication | Yes |
| `clickzetta.schema` | Default schema | No |
| `clickzetta.protocol` | Service protocol override | No |
| `clickzetta.pat` | Personal access token (alternative to username/password) | No |

### Connection String Format

ClickZetta supports a DSN-style connection string:

```
<username>:<password>@<protocol>(<service>)/<schema>?virtualCluster=<vcluster>&workspace=<workspace>&instance=<instance>
```

Components:
- `service`: (required) ClickZetta service endpoint
- `workspace`: (required) Workspace name
- `instance`: (required) Instance name
- `vcluster`: (required) Virtual cluster name
- `username`: (required) Username for authentication
- `password`: (required) Password for authentication
- `schema`: (optional) Default schema, defaults to "public"

:::{note}
Reserved characters in connection string values must be URL-encoded. For example, `@` becomes `%40`.
:::

Examples:

- `admin:secret123@https(api.clickzetta.com)/public?virtualCluster=default&workspace=myworkspace&instance=prod`
- `admin:secret123@https(api.clickzetta.com)/analytics?virtualCluster=default&workspace=myworkspace&instance=prod`

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

## Compatibility

{{ compatibility_info|safe }}

{{ footnotes|safe }}

[clickzetta]: https://www.singdata.com/
