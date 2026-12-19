#!/usr/bin/env python3
import pytest
import time
import os
import uuid
import socket
import pyarrow as pa

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key, minio_access_key
from helpers.s3_tools import list_s3_objects, remove_directory
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, LongType, StructType


# Default schema for test tables
DEFAULT_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    NestedField(field_id=3, name="value", field_type=LongType(), required=False),
)


def wait_for_hms(started_cluster, timeout=120):
    """Wait until the Hive Metastore TCP port 9083 is accepting connections."""
    hive_ip = started_cluster.get_instance_ip("hive")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((hive_ip, 9083), timeout=2):
                return
        except OSError:
            time.sleep(1)
    raise Exception(f"Hive Metastore at {hive_ip}:9083 did not become available within {timeout}s")


def load_hive_catalog(started_cluster):
    return load_catalog(
        "hive",
        **{
            "uri": f"thrift://{started_cluster.get_instance_ip('hive')}:9083",
            "type": "hive",
            "s3.endpoint": f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


def get_tables_from_clickhouse(node, database_name):
    result = node.query(f"SHOW TABLES FROM {database_name}", ignore_error=True)
    if result.strip():
        return sorted([line.strip() for line in result.strip().split('\n')])
    return []


@pytest.fixture(scope="module")
def started_cluster():
    cluster = ClickHouseCluster(__file__)
    try:
        cluster.add_instance(
            "node1",
            user_configs=["users.xml"],
            with_hms_catalog=True,
            stay_alive=True,
        )
        cluster.start()
        time.sleep(10)
        yield cluster
    finally:
        cluster.shutdown()


def test_nested_struct_field_names(started_cluster):
    wait_for_hms(started_cluster)
    node = started_cluster.instances["node1"]
    catalog = load_hive_catalog(started_cluster)
    database = f"nested_struct_{uuid.uuid4().hex}"
    identifier = f"{database}.events"
    table_name = f"{database}.`{identifier}`"
    prefix = f"data/{database}/events"
    details = StructType(
        NestedField(2, "a", StructType(NestedField(4, "x", LongType()))),
        NestedField(3, "b", StructType(NestedField(5, "x", LongType()))),
    )
    catalog.create_namespace(database)
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "details", details)),
        location=f"s3a://warehouse-hms/{prefix}",
    )
    try:
        table.append(pa.table({"details": [{"a": {"x": 10}, "b": {"x": 20}}]}))
        node.query(
            f"CREATE DATABASE {database} "
            f"ENGINE = DataLakeCatalog('thrift://hive:9083', '{minio_access_key}', '{minio_secret_key}') "
            "SETTINGS catalog_type = 'hive', warehouse = 'warehouse_test', "
            "storage_endpoint = 'http://minio1:9001'"
        )
        expected = "Tuple(a Tuple(x Nullable(Int64)), b Tuple(x Nullable(Int64)))"
        ddl = node.query(f"SHOW CREATE TABLE {table_name} FORMAT TSVRaw")
        assert "".join(expected.split()) in "".join(ddl.split())
        assert node.query(
            f"SELECT type FROM system.columns WHERE database = '{database}' "
            f"AND table = '{identifier}' AND name = 'details'",
            settings={"show_data_lake_catalogs_in_system_tables": 1},
        ).strip() == expected
        description = node.query(
            f"DESCRIBE TABLE {table_name}", settings={"print_pretty_type_names": 0}
        )
        assert description.split("\t")[1] == expected
        assert node.query(f"SELECT details.a.x, details.b.x FROM {table_name}") == "10\t20\n"
    finally:
        node.query(f"DROP DATABASE IF EXISTS {database}")
        catalog.drop_table(identifier)
        catalog.drop_namespace(database)
        remove_directory(started_cluster.minio_client, "warehouse-hms", prefix)


def test_insert_rejected_before_staging_files(started_cluster):
    wait_for_hms(started_cluster)
    node = started_cluster.instances["node1"]
    catalog = load_hive_catalog(started_cluster)
    namespace = f"insert_rejected_{uuid.uuid4().hex}"
    database = namespace
    identifier = f"{namespace}.events"
    table_name = f"{database}.`{identifier}`"
    prefix = f"data/{namespace}/events/"
    bucket = "warehouse-hms"

    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False)
        ),
        location=f"s3a://{bucket}/{prefix.rstrip('/')}",
    )
    try:
        table.append(pa.table({"id": pa.array([1], type=pa.int64())}))
        node.query(
            f"CREATE DATABASE {database} "
            f"ENGINE = DataLakeCatalog('thrift://hive:9083', '{minio_access_key}', '{minio_secret_key}') "
            "SETTINGS catalog_type = 'hive', warehouse = 'warehouse_test', "
            "storage_endpoint = 'http://minio1:9001'"
        )
        assert node.query(f"SELECT id FROM {table_name}") == "1\n"
        baseline_files = set(list_s3_objects(started_cluster.minio_client, bucket, prefix))
        assert baseline_files

        error = node.query_and_get_error(
            f"INSERT INTO {table_name} VALUES (2)",
            settings={"allow_insert_into_iceberg": 1},
        )
        assert "NOT_IMPLEMENTED" in error
        assert "Catalog does not support Iceberg inserts" in error
        assert set(list_s3_objects(started_cluster.minio_client, bucket, prefix)) == baseline_files
        assert node.query(f"SELECT id FROM {table_name}") == "1\n"
    finally:
        node.query(f"DROP DATABASE IF EXISTS {database}")
        catalog.drop_table(identifier)
        catalog.drop_namespace(namespace)
        remove_directory(started_cluster.minio_client, bucket, prefix.rstrip("/"))


def test_ttransport_exception_restart_service(started_cluster):
    password = os.environ.get('MINIO_PASSWORD', '[HIDDEN]')

    node = started_cluster.instances["node1"]

    # Catalog initialization now happens in the DatabaseDataLake constructor, so
    # CREATE DATABASE connects to the Hive Metastore eagerly. Make sure the
    # metastore is accepting connections before issuing it, otherwise the
    # statement fails with a TTransportException during construction.
    wait_for_hms(started_cluster)

    node.query(f"""
        CREATE DATABASE IF NOT EXISTS lake_test
        ENGINE = DataLakeCatalog('thrift://hive:9083', 'minio', '{password}')
        SETTINGS catalog_type = 'hive',
                 warehouse = 'warehouse_test',
                 storage_endpoint = 'http://minio:9000/warehouse-hms/data/'
    """)

    catalog = load_hive_catalog(started_cluster)
    namespace = f"test_namespace_{uuid.uuid4().hex[:8]}"
    table_names = [f"table_{i}" for i in range(3)]

    wait_for_hms(started_cluster)
    catalog.create_namespace(namespace)
    for table_name in table_names:
        catalog.create_table(
            identifier=f"{namespace}.{table_name}",
            schema=DEFAULT_SCHEMA,
            location=f"s3a://warehouse-hms/data/{namespace}/{table_name}",
        )

    tables_before = get_tables_from_clickhouse(node, "lake_test")
    expected_tables = [f"{namespace}.{table_name}" for table_name in table_names]

    assert all(table in tables_before for table in expected_tables), (
        f"Not all expected tables found. Expected: {expected_tables}, Got: {tables_before}"
    )

    started_cluster.restart_service("hive")
    # Give the old HMS process time to stop before probing the new one.
    time.sleep(2)
    wait_for_hms(started_cluster)

    tables_after = get_tables_from_clickhouse(node, "lake_test")
    assert sorted(tables_before) == sorted(tables_after), (
        f"Tables list changed after restart. Before: {sorted(tables_before)}, After: {sorted(tables_after)}"
    )

    node.query("DROP DATABASE IF EXISTS lake_test")
