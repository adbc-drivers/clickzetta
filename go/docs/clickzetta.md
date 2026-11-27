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
    db_kwargs={
        "adbc.clickzetta.service": "your-service-endpoint",
        "adbc.clickzetta.workspace": "your-workspace",
        "adbc.clickzetta.instance": "your-instance",
        "adbc.clickzetta.vcluster": "your-vcluster",
        "username": "your-username",
        "password": "your-password",
        "adbc.clickzetta.schema": "public",
    },
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.

### Connection Options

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
