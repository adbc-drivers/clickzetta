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

import adbc_driver_manager.dbapi
from adbc_drivers_validation import model
from adbc_drivers_validation.tests.connection import (
    TestConnection as BaseTestConnection,
)
from adbc_drivers_validation.tests.connection import (
    generate_tests,
)

from . import clickzetta


class TestConnection(BaseTestConnection):
    def test_get_objects_schema(
        self, conn: adbc_driver_manager.dbapi.Connection, driver: model.DriverQuirks
    ) -> None:
        objects = (
            conn.adbc_get_objects(
                depth="db_schemas",
            )
            .read_all()
            .to_pylist()
        )
        schemas = [
            schema["db_schema_name"]
            for obj in objects
            for schema in obj["catalog_db_schemas"]
        ]
        assert sorted(set(schemas)) == sorted(schemas)
        assert driver.features.current_schema in schemas

    def test_get_objects_table_not_exist(
        self,
        conn: adbc_driver_manager.dbapi.Connection,
        driver: model.DriverQuirks,
    ) -> None:
        table_name = "getobjectstest2"
        with conn.cursor() as cursor:
            try:
                cursor.execute(driver.drop_table(table_name=table_name))
            except adbc_driver_manager.Error as e:
                if not driver.is_table_not_found(table_name=table_name, error=e):
                    raise

        objects = (
            conn.adbc_get_objects(
                depth="tables",
                db_schema_filter=driver.features.current_schema,
            )
            .read_all()
            .to_pylist()
        )
        tables = [
            (schema["db_schema_name"], table["table_name"])
            for obj in objects
            for schema in obj["catalog_db_schemas"]
            for table in schema["db_schema_tables"]
        ]
        assert sorted(set(tables)) == sorted(tables)
        table_id = (driver.features.current_schema, table_name)
        assert table_id not in tables

    def test_get_objects_table_present(
        self,
        conn: adbc_driver_manager.dbapi.Connection,
        driver: model.DriverQuirks,
        get_objects_table,
    ) -> None:
        table_id = get_objects_table
        objects = (
            conn.adbc_get_objects(
                depth="tables",
                db_schema_filter=driver.features.current_schema,
            )
            .read_all()
            .to_pylist()
        )
        tables = [
            (schema["db_schema_name"], table["table_name"])
            for obj in objects
            for schema in obj["catalog_db_schemas"]
            for table in schema["db_schema_tables"]
        ]
        assert sorted(set(tables)) == sorted(tables)
        # Adjust table_id format for ClickZetta (no catalog)
        assert (table_id[1], table_id[2]) in tables or table_id in tables


def pytest_generate_tests(metafunc) -> None:
    quirks = [clickzetta.get_quirks(metafunc.config.getoption("vendor_version"))]
    return generate_tests(quirks, metafunc)
