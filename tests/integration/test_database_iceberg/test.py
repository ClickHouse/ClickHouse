import io
import json
import logging
import psycopg2
import random
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import avro.schema as avro_schema
import pyarrow as pa
import pytest
import requests
import pytz
from avro.datafile import DataFileReader, DataFileWriter
from avro.io import DatumReader, DatumWriter
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform, TruncateTransform
from pyiceberg.types import (
    DoubleType,
    LongType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
    TimestamptzType
)

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_secret_key, minio_access_key
from helpers.client import QueryRuntimeException
from helpers.s3_tools import get_file_contents, list_s3_objects
from helpers.resource_soak import QueryLog, ResourceSampler, soak_iterations

BASE_URL = "http://rest:8181/v1"

CATALOG_NAME = "demo"

# port of programs/server/config.xml, the base config of integration instances
POSTGRESQL_PORT = 9005

DEFAULT_SCHEMA = Schema(
    NestedField(
        field_id=1, name="datetime", field_type=TimestampType(), required=False
    ),
    NestedField(field_id=2, name="symbol", field_type=StringType(), required=False),
    NestedField(field_id=3, name="bid", field_type=DoubleType(), required=False),
    NestedField(field_id=4, name="ask", field_type=DoubleType(), required=False),
    NestedField(
        field_id=5,
        name="details",
        field_type=StructType(
            NestedField(
                field_id=4,
                name="created_by",
                field_type=StringType(),
                required=False,
            ),
        ),
        required=False,
    ),
)

DEFAULT_CREATE_TABLE = "CREATE TABLE {}.`{}.{}`\\n(\\n    `datetime` Nullable(DateTime64(6)),\\n    `symbol` Nullable(String),\\n    `bid` Nullable(Float64),\\n    `ask` Nullable(Float64),\\n    `details` Tuple(created_by Nullable(String))\\n)\\nENGINE = Iceberg(\\'http://minio1:9001/warehouse-rest/data/\\', \\'minio\\', \\'[HIDDEN]\\')\\nPARTITION BY icebergDay(datetime)\\nORDER BY symbol\n"

DEFAULT_PARTITION_SPEC = PartitionSpec(
    PartitionField(
        source_id=1, field_id=1000, transform=DayTransform(), name="datetime_day"
    )
)

DEFAULT_SORT_ORDER = SortOrder(SortField(source_id=2, transform=IdentityTransform()))

def list_namespaces(started_cluster):
    base_url_local = f"http://localhost:{started_cluster.iceberg_rest_catalog_port}/v1"
    response = requests.get(f"{base_url_local}/namespaces")
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Failed to list namespaces: {response.status_code}")


def load_catalog_impl(started_cluster):
    base_url_local_raw = f"http://localhost:{started_cluster.iceberg_rest_catalog_port}"
    return load_catalog(
        CATALOG_NAME,
        **{
            "uri": base_url_local_raw,
            "type": "rest",
            "s3.endpoint": f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
            # The REST catalog server closes a keep-alive connection after 30 s idle, and a request sent as it
            # closes gets no response, so do not reuse connections.
            "header.Connection": "close",
        },
    )


def create_table(
    catalog,
    namespace,
    table,
    schema=DEFAULT_SCHEMA,
    partition_spec=DEFAULT_PARTITION_SPEC,
    sort_order=DEFAULT_SORT_ORDER,
):
    return catalog.create_table(
        identifier=f"{namespace}.{table}",
        schema=schema,
        location="s3://warehouse-rest/data",
        partition_spec=partition_spec,
        sort_order=sort_order,
    )


def generate_record():
    return {
        "datetime": datetime.now(),
        "symbol": str("kek"),
        "bid": round(random.uniform(100, 200), 2),
        "ask": round(random.uniform(200, 300), 2),
        "details": {"created_by": "Alice Smith"},
    }


def create_clickhouse_iceberg_database(
    started_cluster, node, name, additional_settings={}
):
    settings = {
        "catalog_type": "rest",
        "warehouse": "demo",
        "storage_endpoint": "http://minio1:9001/warehouse-rest",
    }

    settings.update(additional_settings)

    node.query(
        f"""
DROP DATABASE IF EXISTS {name};
CREATE DATABASE {name} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k+"="+repr(v) for k, v in settings.items()))}
    """,
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    show_result = node.query(f"SHOW DATABASE {name}")
    assert minio_secret_key not in show_result
    assert "HIDDEN" in show_result

def create_clickhouse_iceberg_table(
    started_cluster, node, database_name, table_name, schema, additional_settings={}
):
    settings_suffix = "" if len(additional_settings) == 0 else f"SETTINGS {",".join((k+"="+repr(v) for k, v in additional_settings.items()))}"
    node.query(
        f"""
CREATE TABLE {CATALOG_NAME}.`{database_name}.{table_name}` {schema} ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')
{settings_suffix}
    """,
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

def drop_clickhouse_iceberg_table(
    node, database_name, table_name, if_exists=False
):
    if if_exists:
        node.query(
            f"""
    DROP TABLE IF EXISTS {CATALOG_NAME}.`{database_name}.{table_name}`
        """
        )
    else:
        node.query(
            f"""
    DROP TABLE {CATALOG_NAME}.`{database_name}.{table_name}`
        """
        )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node1",
            main_configs=[
                "configs/backups.xml",
                "configs/cluster.xml",
                "configs/text_log.xml",
                "configs/display_secrets.xml",
            ],
            user_configs=[],
            stay_alive=True,
            with_iceberg_catalog=True,
            with_zookeeper=True,
        )

        cluster.add_instance(
            "node2",
            main_configs=[
                "configs/backups.xml",
                "configs/cluster.xml",
                "configs/text_log.xml",
            ],
            user_configs=["configs/delete_data_on_drop.xml"],
            stay_alive=True,
            with_iceberg_catalog=True,
            with_zookeeper=True,
        )

        logging.info("Starting cluster...")
        cluster.start()

        # TODO: properly wait for container
        time.sleep(10)

        yield cluster

    finally:
        cluster.shutdown()


def test_list_tables(started_cluster):
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace_1 = f"{root_namespace}.testA.A"
    namespace_2 = f"{root_namespace}.testB.B"
    namespace_1_tables = ["tableA", "tableB"]
    namespace_2_tables = ["tableC", "tableD"]

    catalog = load_catalog_impl(started_cluster)

    for namespace in [namespace_1, namespace_2]:
        catalog.create_namespace(namespace)

    found = False
    for namespace_list in list_namespaces(started_cluster)["namespaces"]:
        if root_namespace == namespace_list[0]:
            found = True
            break
    assert found

    found = False
    for namespace_list in catalog.list_namespaces():
        if root_namespace == namespace_list[0]:
            found = True
            break
    assert found

    for namespace in [namespace_1, namespace_2]:
        assert len(catalog.list_tables(namespace)) == 0

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    tables_list = ""
    for table in namespace_1_tables:
        create_table(catalog, namespace_1, table)
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_1}.{table}"

    for table in namespace_2_tables:
        create_table(catalog, namespace_2, table)
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_2}.{table}"

    assert (
        tables_list
        == node.query(
            f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' and name ILIKE '{root_namespace}%' ORDER BY name SETTINGS show_data_lake_catalogs_in_system_tables = true"
        ).strip()
    )
    node.restart_clickhouse()
    assert (
        tables_list
        == node.query(
            f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' and name ILIKE '{root_namespace}%' ORDER BY name SETTINGS show_data_lake_catalogs_in_system_tables = true"
        ).strip()
    )

    expected = DEFAULT_CREATE_TABLE.format(CATALOG_NAME, namespace_2, "tableC")
    assert expected == node.query(
        f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace_2}.tableC`"
    )


def escape_like_literal(s):
    # Escape SQL LIKE wildcards (`%`, `_`) and `\` so the value matches literally
    # (ClickHouse keeps the backslash, so one backslash in the query text suffices).
    return re.sub(r"([\\%_])", r"\\\1", s)


def test_namespace_filter_pushdown(started_cluster):
    """
    Verify that `system.tables` predicates that fully bind the namespace
    (`name = '<ns>.<table>'`, `name LIKE '<ns>.%'`) only fetch the table list
    from the targeted namespace instead of enumerating the whole catalog.
    See issue #105022.

    Checking the result rows alone is not enough: an implementation that lists
    the whole catalog and filters in memory would return the same rows. To prove
    the scoped catalog API is actually used we also count the per-namespace
    `Received tables response for namespace: <ns>` log line that `RestCatalog`
    emits for every namespace whose `.../tables` endpoint it hits. A scoped query
    must bump the count for the targeted namespace while leaving the sibling
    namespace untouched; a regression to a full-catalog scan would also fetch the
    sibling and fail the assertion.
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace_1 = f"{root_namespace}.target.scope"
    namespace_2 = f"{root_namespace}.other.scope"
    namespace_1_tables = ["scoped_a", "scoped_b"]
    namespace_2_tables = ["other_a", "other_b"]

    catalog = load_catalog_impl(started_cluster)

    for namespace in [namespace_1, namespace_2]:
        catalog.create_namespace(namespace)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    for table in namespace_1_tables:
        create_table(catalog, namespace_1, table)
    for table in namespace_2_tables:
        create_table(catalog, namespace_2, table)

    def namespace_listings(namespace):
        # Number of times RestCatalog has fetched the table list of `namespace`
        # so far. `count_in_log` only scans the current (non-rotated) log file,
        # which is what we want for before/after deltas within a single test.
        return int(
            node.count_in_log(f"Received tables response for namespace: {namespace}")
        )

    def assert_scoped(query, expected):
        # Run a query that should be scoped to `namespace_1` and assert both the
        # result rows and that only the target namespace's table list was fetched.
        before_target = namespace_listings(namespace_1)
        before_sibling = namespace_listings(namespace_2)

        assert expected == node.query(query).strip()

        # The catalog requests run on a background thread pool, so the log line
        # may land slightly after the query returns. Wait for the target listing
        # to confirm the query really reached the catalog before checking that the
        # sibling was left alone.
        for _ in range(30):
            if namespace_listings(namespace_1) > before_target:
                break
            time.sleep(0.5)
        else:
            raise AssertionError(
                f"Scoped query did not fetch the table list of '{namespace_1}': {query}"
            )

        assert namespace_listings(namespace_2) == before_sibling, (
            f"Scoped query for '{namespace_1}' also fetched the sibling namespace "
            f"'{namespace_2}' — namespace push-down regressed to a full-catalog "
            f"scan: {query}"
        )

    expected_ns1 = "\n".join(sorted(f"{namespace_1}.{t}" for t in namespace_1_tables))

    # Case-sensitive LIKE pushdown. The namespace's literal `_` is a LIKE wildcard,
    # so escape it (`\_`) to bind the namespace exactly.
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND name LIKE '{escape_like_literal(namespace_1)}.%' ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        expected_ns1,
    )

    # `startsWith` pushdown, pinned directly: the analyzer rewrites perfect-prefix
    # `name LIKE 'prefix%'` to `startsWith(name, 'prefix')`, which must also scope.
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND startsWith(name, '{namespace_1}.') ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        expected_ns1,
    )

    # The same query written as `LIKE`, with the rewrite forced on, to guard the
    # analyzer-rewrite path end-to-end even if the default flips in the future.
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND name LIKE '{escape_like_literal(namespace_1)}.%' ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true, optimize_rewrite_like_perfect_affix = 1",
        expected_ns1,
    )

    # Equality pushdown for a fully-qualified table name.
    one_table = f"{namespace_1}.{namespace_1_tables[0]}"
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND name = '{one_table}' ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        one_table,
    )

    # `IN` pushdown: an `IN` list scopes to the namespaces of its names, exactly like the
    # equality it generalizes. Both names here live in the target namespace, so the sibling
    # must still be left alone.
    in_list = ", ".join(f"'{namespace_1}.{t}'" for t in namespace_1_tables)
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND name IN ({in_list}) ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        expected_ns1,
    )

    # The same through a disjunction, which the analyzer keeps as an `OR` of equalities.
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' "
        f"AND (name = '{namespace_1}.{namespace_1_tables[0]}' OR name = '{namespace_1}.{namespace_1_tables[1]}') ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        expected_ns1,
    )

    # `IN (SELECT ...)`: the set of a subquery is only built when the pipeline runs, long after
    # the catalog has been listed, so the filter extraction builds it on the spot. Without that
    # the query silently falls back to listing the whole catalog.
    subquery = " UNION ALL ".join(
        f"SELECT '{namespace_1}.{t}'" for t in namespace_1_tables
    )
    assert_scoped(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' AND name IN ({subquery}) ORDER BY name "
        "SETTINGS show_data_lake_catalogs_in_system_tables = true",
        expected_ns1,
    )


def test_iceberg_history_namespace_filter_pushdown(started_cluster):
    """
    A predicate on `system.iceberg_history.table` must be passed to the REST
    catalog so ClickHouse requests the target namespace's table list only.

    The result alone cannot prove pushdown because filtering after a full catalog
    scan returns the same rows. `RestCatalog` logs every namespace whose `/tables`
    endpoint it requests, so this test verifies that the target request happens
    and the sibling request does not.
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    target_namespace = f"{root_namespace}.target"
    sibling_namespace = f"{root_namespace}.sibling"
    table_name = "history_table"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(target_namespace)
    catalog.create_namespace(sibling_namespace)

    target_table = create_table(catalog, target_namespace, table_name)
    target_table.append(pa.Table.from_pylist([generate_record()]))
    sibling_table = create_table(catalog, sibling_namespace, table_name)
    sibling_table.append(pa.Table.from_pylist([generate_record()]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    target_table_name = f"{target_namespace}.{table_name}"
    target_log_message = (
        f"Received tables response for namespace: {target_namespace}"
    )
    sibling_log_message = (
        f"Received tables response for namespace: {sibling_namespace}"
    )

    predicates = [
        f"table = '{target_table_name}'",
        f"table LIKE '{escape_like_literal(target_namespace)}.%'",
    ]
    for predicate in predicates:
        target_requests_before = int(node.count_in_log(target_log_message))
        sibling_requests_before = int(node.count_in_log(sibling_log_message))

        result = node.query(
            f"SELECT DISTINCT table FROM system.iceberg_history "
            f"WHERE database = '{CATALOG_NAME}' AND {predicate}"
        ).strip()

        assert result == target_table_name
        node.wait_for_log_line(
            re.escape(target_log_message),
            repetitions=target_requests_before + 1,
            look_behind_lines="+1",
            timeout=15,
        )

        assert int(node.count_in_log(target_log_message)) == target_requests_before + 1
        assert int(node.count_in_log(sibling_log_message)) == sibling_requests_before


def test_iceberg_history_skips_broken_tables(started_cluster):
    """`system.iceberg_history` logs and skips tables whose metadata cannot be resolved."""
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "history_table"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    table = create_table(catalog, namespace, table_name)
    table.append(pa.Table.from_pylist([generate_record()]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    qualified_table_name = f"{namespace}.{table_name}"
    query = (
        f"SELECT DISTINCT table FROM system.iceberg_history "
        f"WHERE database = '{CATALOG_NAME}' AND table = '{qualified_table_name}' "
        "SETTINGS database_datalake_require_metadata_access = 0"
    )
    assert node.query(query).strip() == qualified_table_name

    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")
    try:
        assert node.query(query).strip() == ""
        node.wait_for_log_line(
            re.escape(f"Ignoring broken table {CATALOG_NAME}.{qualified_table_name}")
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")

    assert node.query(query).strip() == qualified_table_name


def test_check_database(started_cluster):
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace_1 = f"{root_namespace}.testA.A"
    namespace_2 = f"{root_namespace}.testB.B"
    namespace_1_tables = ["tableA", "tableB"]
    namespace_2_tables = ["tableC", "tableD"]

    catalog = load_catalog_impl(started_cluster)

    for namespace in [namespace_1, namespace_2]:
        catalog.create_namespace(namespace)

    for namespace in [namespace_1, namespace_2]:
        assert len(catalog.list_tables(namespace)) == 0

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    tables_list = ""
    for table in namespace_1_tables:
        create_table(catalog, namespace_1, table)
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_1}.{table}"

    for table in namespace_2_tables:
        create_table(catalog, namespace_2, table)
        if len(tables_list) > 0:
            tables_list += "\n"
        tables_list += f"{namespace_2}.{table}"

    assert (
            tables_list
            == node.query(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' and name ILIKE '{root_namespace}%' ORDER BY name SETTINGS show_data_lake_catalogs_in_system_tables = true"
    ).strip()
    )
    node.restart_clickhouse()
    assert (
            tables_list
            == node.query(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' and name ILIKE '{root_namespace}%' ORDER BY name SETTINGS show_data_lake_catalogs_in_system_tables = true"
    ).strip()
    )

    node.query(
        f"CHECK DATABASE {CATALOG_NAME}"
    )

    try:
        node.query(
            "SYSTEM ENABLE FAILPOINT check_database_datalake_negative"
        )

        assert "fault when checking database" in node.query_and_get_error(
            f"CHECK DATABASE {CATALOG_NAME}"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT check_database_datalake_negative"
        )


def test_many_namespaces(started_cluster):
    node = started_cluster.instances["node1"]
    root_namespace_1 = f"A_{uuid.uuid4()}"
    root_namespace_2 = f"B_{uuid.uuid4()}"
    namespaces = [
        f"{root_namespace_1}",
        f"{root_namespace_1}.B.C",
        f"{root_namespace_1}.B.C.D",
        f"{root_namespace_1}.B.C.D.E",
        f"{root_namespace_2}",
        f"{root_namespace_2}.C",
        f"{root_namespace_2}.CC",
    ]
    tables = ["A", "B", "C"]
    catalog = load_catalog_impl(started_cluster)

    for namespace in namespaces:
        catalog.create_namespace(namespace)
        for table in tables:
            create_table(catalog, namespace, table)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    for namespace in namespaces:
        for table in tables:
            table_name = f"{namespace}.{table}"
            assert int(
                node.query(
                    f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' and name = '{table_name}' SETTINGS show_data_lake_catalogs_in_system_tables = true"
                )
            )


def test_select(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    namespace = f"{root_namespace}.A.B.C"
    namespaces_to_create = [
        root_namespace,
        f"{root_namespace}.A",
        f"{root_namespace}.A.B",
        f"{root_namespace}.A.B.C",
    ]

    catalog = load_catalog_impl(started_cluster)

    for namespace in namespaces_to_create:
        catalog.create_namespace(namespace)
        assert len(catalog.list_tables(namespace)) == 0

    table = create_table(catalog, namespace, table_name)

    num_rows = 10
    data = [generate_record() for _ in range(num_rows)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    expected = DEFAULT_CREATE_TABLE.format(CATALOG_NAME, namespace, table_name)
    assert expected == node.query(
        f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace}.{table_name}`"
    )

    assert num_rows == int(
        node.query(
            # Regression test: a session temp table used to be pinned by the query context
            # captured in the S3 client refresher and cached with the manifest file in the
            # global IcebergMetadataFilesCache, crashing the graceful restart below with a
            # use-after-free. The SELECT * is required: it reads a manifest file (count()
            # alone is served from the snapshot summary). All statements must stay in one
            # node.query call = one session.
            f"CREATE TEMPORARY TABLE pin_me (x UInt8) ENGINE = Memory;"
            f"SELECT * FROM {CATALOG_NAME}.`{namespace}.{table_name}` FORMAT Null;"
            f"SELECT count() FROM {CATALOG_NAME}.`{namespace}.{table_name}`"
        )
    )

    assert int(node.query(f"SELECT count() FROM system.iceberg_history WHERE table = '{namespace}.{table_name}' and database = '{CATALOG_NAME}'").strip()) == 1

    # Replays the graceful shutdown; the teardown sanitizer check catches the UAF if it regresses.
    node.restart_clickhouse()


def test_hide_sensitive_info(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_hide_sensitive_info_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    namespace = f"{root_namespace}.A"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    create_table(catalog, namespace, table_name)

    def check_secret_hidden(secret, additional_settings):
        settings = {
            "catalog_type": "rest",
            "warehouse": "demo",
            "storage_endpoint": "http://minio1:9001/warehouse-rest",
        }
        settings.update(additional_settings)

        node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")
        try:
            node.query(
                f"""CREATE DATABASE {CATALOG_NAME} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k + "=" + repr(v) for k, v in settings.items()))}""",
                settings={
                    "allow_database_iceberg": 1,
                    "write_full_path_in_iceberg_metadata": 1,
                },
            )
        except QueryRuntimeException as e:
            assert secret not in str(e), (
                f"Secret {secret!r} leaked into CREATE DATABASE error message"
            )
            return

        assert secret not in node.query(f"SHOW CREATE DATABASE {CATALOG_NAME}")

    check_secret_hidden("SECRET_1", {"catalog_credential": "id:SECRET_1"})
    check_secret_hidden("SECRET_2", {"auth_header": "Authorization: SECRET_2"})


def test_no_secrets_in_logs(started_cluster):
    node = started_cluster.instances["node1"]

    db_name = f"iceberg_query_log_{uuid.uuid4().hex}"
    root_namespace = f"log_check_ns_{uuid.uuid4().hex}"
    table_name = f"log_check_tbl_{uuid.uuid4().hex}"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)

    db_settings = {
        "catalog_type": "rest",
        "warehouse": "demo",
        "storage_endpoint": "http://minio1:9001/warehouse-rest",
    }
    qid_db = uuid.uuid4().hex
    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(
        f"""CREATE DATABASE {db_name} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k + "=" + repr(v) for k, v in db_settings.items()))}""",
        query_id=qid_db,
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    qid_table = uuid.uuid4().hex
    node.query(
        f"""CREATE TABLE {db_name}.`{root_namespace}.{table_name}` (x String) ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')""",
        query_id=qid_table,
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    qid_show_db = uuid.uuid4().hex
    show_db_result = node.query(
        f"SHOW CREATE DATABASE {db_name}", query_id=qid_show_db
    )
    assert minio_secret_key not in show_db_result
    assert "[HIDDEN]" in show_db_result

    qid_show_table = uuid.uuid4().hex
    show_table_result = node.query(
        f"SHOW CREATE TABLE {db_name}.`{root_namespace}.{table_name}`",
        query_id=qid_show_table,
    )
    assert minio_secret_key not in show_table_result
    assert "[HIDDEN]" in show_table_result

    node.query("SYSTEM FLUSH LOGS system.query_log")
    node.query("SYSTEM FLUSH LOGS system.text_log")

    for qid in (qid_db, qid_table, qid_show_db, qid_show_table):
        assert (
            int(
                node.query(
                    f"SELECT count() FROM system.query_log WHERE query_id = '{qid}' AND type = 'QueryFinish'"
                ).strip()
            )
            >= 1
        )
        query_text = node.query(
            f"SELECT arrayStringConcat(groupArray(query), '\\n') FROM system.query_log WHERE query_id = '{qid}' AND type = 'QueryFinish'"
        ).strip()
        assert minio_secret_key not in query_text

    text_log_rows = node.query(
        f"""
SELECT message, value1, value2, value3, value4, value5, value6, value7, value8, value9, value10
FROM system.text_log
WHERE query_id IN ('{qid_db}', '{qid_table}', '{qid_show_db}', '{qid_show_table}')
FORMAT JSONEachRow
"""
    ).strip()
    assert text_log_rows
    for line in text_log_rows.split("\n"):
        row = json.loads(line)
        for val in row.values():
            if isinstance(val, str):
                assert minio_secret_key not in val


def test_tables_with_same_location(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_tables_with_same_location_{uuid.uuid4()}"
    namespace = f"{test_ref}_namespace"
    catalog = load_catalog_impl(started_cluster)

    table_name = f"{test_ref}_table"
    table_name_2 = f"{test_ref}_table_2"

    catalog.create_namespace(namespace)
    table = create_table(catalog, namespace, table_name)
    table_2 = create_table(catalog, namespace, table_name_2)

    def record(key):
        return {
            "datetime": datetime.now(),
            "symbol": str(key),
            "bid": round(random.uniform(100, 200), 2),
            "ask": round(random.uniform(200, 300), 2),
            "details": {"created_by": "Alice Smith"},
        }

    data = [record('aaa') for _ in range(3)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    data = [record('bbb') for _ in range(3)]
    df = pa.Table.from_pylist(data)
    table_2.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    assert 'aaa\naaa\naaa' == node.query(f"SELECT symbol FROM {CATALOG_NAME}.`{namespace}.{table_name}`").strip()
    assert 'bbb\nbbb\nbbb' == node.query(f"SELECT symbol FROM {CATALOG_NAME}.`{namespace}.{table_name_2}`").strip()


def test_backup_database(started_cluster):
    node = started_cluster.instances["node1"]
    create_clickhouse_iceberg_database(started_cluster, node, "backup_database")

    backup_id = uuid.uuid4().hex
    backup_name = f"File('/backups/test_backup_{backup_id}/')"

    node.query(f"BACKUP DATABASE backup_database TO {backup_name}")
    node.query("DROP DATABASE backup_database SYNC")
    assert "backup_database" not in node.query("SHOW DATABASES")

    node.query(f"RESTORE DATABASE backup_database FROM {backup_name}", settings={"allow_database_iceberg": 1})
    assert (
        node.query("SHOW CREATE DATABASE backup_database")
        == "CREATE DATABASE backup_database\\nENGINE = DataLakeCatalog(\\'http://rest:8181/v1\\', \\'minio\\', \\'[HIDDEN]\\')\\nSETTINGS catalog_type = \\'rest\\', warehouse = \\'demo\\', storage_endpoint = \\'http://minio1:9001/warehouse-rest\\'\n"
    )


def test_restore_database_replace_external_to_null(started_cluster):
    node = started_cluster.instances["node1"]
    db_name = "backup_database_null"
    create_clickhouse_iceberg_database(started_cluster, node, db_name)

    backup_id = uuid.uuid4().hex
    backup_name = f"File('/backups/test_backup_{backup_id}/')"

    node.query(f"BACKUP DATABASE {db_name} TO {backup_name}")
    node.query(f"DROP DATABASE {db_name} SYNC")
    assert db_name not in node.query("SHOW DATABASES")

    node.query(
        f"RESTORE DATABASE {db_name} FROM {backup_name}",
        settings={
            "restore_replace_external_engines_to_null": 1,
            "restore_replace_external_table_functions_to_null": 1,
            "restore_replace_external_dictionary_source_to_null": 1,
        },
    )
    assert db_name not in node.query("SHOW DATABASES")


def test_non_existing_tables(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    namespace = f"{root_namespace}.A.B.C"
    namespaces_to_create = [
        root_namespace,
        f"{root_namespace}.A",
        f"{root_namespace}.A.B",
        f"{root_namespace}.A.B.C",
    ]

    catalog = load_catalog_impl(started_cluster)

    for namespace in namespaces_to_create:
        catalog.create_namespace(namespace)
        assert len(catalog.list_tables(namespace)) == 0

    table = create_table(catalog, namespace, table_name)

    num_rows = 10
    data = [generate_record() for _ in range(num_rows)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    expected = DEFAULT_CREATE_TABLE.format(CATALOG_NAME, namespace, table_name)
    assert expected == node.query(
        f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace}.{table_name}`"
    )

    try:
        node.query(
            f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace}.qweqwe`"
        )
    except Exception as e:
        assert "DB::Exception: Table" in str(e)
        assert "doesn't exist" in str(e)

    try:
        node.query(
            f"SHOW CREATE TABLE {CATALOG_NAME}.`qweqwe.qweqwe`"
        )
    except Exception as e:
        assert "DB::Exception: Table" in str(e)
        assert "doesn't exist" in str(e)


def test_timestamps(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)

    schema = Schema(
        NestedField(
            field_id=1, name="timestamp", field_type=TimestampType(), required=False
        ),
        NestedField(
            field_id=2,
            name="timestamptz",
            field_type=TimestamptzType(),
            required=False,
        ),
    )
    table = create_table(catalog, root_namespace, table_name, schema)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    data = [
        {
            "timestamp": datetime(2024, 1, 1, hour=12, minute=0, second=0, microsecond=0),
            "timestamptz": datetime(
                2024,
                1,
                1,
                hour=12,
                minute=0,
                second=0,
                microsecond=0,
                tzinfo=pytz.timezone("UTC"),
            )
        }
    ]
    df = pa.Table.from_pylist(data)
    table.append(df)

    assert node.query(f"SHOW CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}`") == f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}`\\n(\\n    `timestamp` Nullable(DateTime64(6)),\\n    `timestamptz` Nullable(DateTime64(6, \\'UTC\\'))\\n)\\nENGINE = Iceberg(\\'http://minio1:9001/warehouse-rest/data/\\', \\'minio\\', \\'[HIDDEN]\\')\\nPARTITION BY icebergDay(timestamp)\\nORDER BY timestamptz\n"
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "2024-01-01 12:00:00.000000\t2024-01-01 12:00:00.000000\n"

    berlin_catalog = f"{CATALOG_NAME}_berlin"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        berlin_catalog,
        {"iceberg_timezone_for_timestamptz": "Europe/Berlin"},
    )
    berlin_table = f"{berlin_catalog}.`{root_namespace}.{table_name}`"
    assert node.query(
        f"SELECT type FROM system.columns WHERE database = '{berlin_catalog}' AND table = '{root_namespace}.{table_name}' AND name = 'timestamptz'",
        settings={"show_data_lake_catalogs_in_system_tables": 1},
    ) == "Nullable(DateTime64(6, \\'Europe/Berlin\\'))\n"
    assert node.query(
        f"SELECT toTypeName(timestamptz), timestamptz, toUnixTimestamp(timestamptz) FROM {berlin_table}"
    ) == "Nullable(DateTime64(6, \\'Europe/Berlin\\'))\t2024-01-01 13:00:00.000000\t1704110400\n"
    assert node.query(
        f"SELECT count() FROM {berlin_table} WHERE timestamptz = '2024-01-01 13:00:00'"
    ) == "1\n"
    node.query(f"DROP DATABASE {berlin_catalog}")


def test_insert(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)

    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'));", settings={"allow_insert_into_iceberg": 1, 'write_full_path_in_iceberg_metadata': 1})
    catalog.load_table(f"{root_namespace}.{table_name}")
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "\\N\tAAPL\t193.24\t193.31\t('bot')\n"

    node.query(f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES (NULL, 'Pavel Ivanov (pudge1000-7) pereezhai v amsterdam', 193.24, 193.31, tuple('bot'));", settings={"allow_insert_into_iceberg": 1, 'write_full_path_in_iceberg_metadata': 1})
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}` ORDER BY ALL") == "\\N\tAAPL\t193.24\t193.31\t('bot')\n\\N\tPavel Ivanov (pudge1000-7) pereezhai v amsterdam\t193.24\t193.31\t('bot')\n"


def test_insert_snapshot_interval(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_insert_snapshot_interval_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        "max_insert_threads": 1,
        "max_threads": 1,
        "max_block_size": 100,
        "min_insert_block_size_rows": 100,
        "min_insert_block_size_bytes": 0,
    }

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int64)")

    node.query(f"INSERT INTO {table_ref} SELECT number FROM numbers(1000)", settings=write_settings)
    node.query(
        f"INSERT INTO {table_ref} SELECT number + 1000 FROM numbers(1000)",
        settings={**write_settings, "iceberg_insert_snapshot_interval_minutes": 0.0000002},
    )

    catalog = load_catalog_impl(started_cluster)
    table = catalog.load_table(f"{root_namespace}.{table_name}")
    snapshots = table.metadata.snapshots
    assert len(snapshots) == 11
    for parent, child in zip(snapshots, snapshots[1:]):
        assert child.parent_snapshot_id == parent.snapshot_id
    assert [int(s.summary["added-records"]) for s in snapshots] == [1000] + [100] * 10
    assert table.metadata.current_snapshot_id == snapshots[-1].snapshot_id
    assert len(table.scan().to_arrow()) == 2000

    assert node.query(f"SELECT count(), sum(x) FROM {table_ref}") == f"2000\t{sum(range(2000))}\n"


def test_plain_optimize_rejected_with_catalog(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_plain_optimize_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)
    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME, additional_settings={"allow_experimental_iceberg_compaction": 0}
    )

    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    node.query(
        f"INSERT INTO {table_ref} VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'))",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    def catalog_state():
        table = catalog.load_table(f"{root_namespace}.{table_name}")
        return table.metadata_location, table.metadata.current_snapshot_id

    state_before = catalog_state()
    rows_before = node.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL")

    with pytest.raises(QueryRuntimeException) as exc_info:
        node.query(f"OPTIMIZE TABLE {table_ref}", settings={"allow_experimental_iceberg_compaction": 1})

    error = str(exc_info.value)
    assert (
        "OPTIMIZE is not supported for catalog-backed Iceberg tables in this build" in error
        or "Enable `allow_experimental_iceberg_compaction` setting to call OPTIMIZE for Iceberg tables." in error
    ), error
    assert catalog_state() == state_before
    assert node.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL") == rows_before


def test_optimize_modifiers_rejected_with_catalog(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_optimize_modifiers_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)
    for node in [node1, node2]:
        create_clickhouse_iceberg_database(
            started_cluster, node, CATALOG_NAME, additional_settings={"allow_experimental_iceberg_compaction": 0}
        )

    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    node1.query(
        f"INSERT INTO {table_ref} VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'))",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    def catalog_state():
        table = catalog.load_table(f"{root_namespace}.{table_name}")
        return table.metadata_location, table.metadata.current_snapshot_id

    state_before = catalog_state()
    rows_before = node1.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL")

    parallel_replicas_settings = {
        "parallel_replicas_for_cluster_engines": 1,
        "enable_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
    }
    # Without parallel replicas the table is a `StorageObjectStorage`, with them a `StorageObjectStorageCluster`.
    for extra_settings in [{}, parallel_replicas_settings]:
        for modifiers, message in [
            ("DEDUPLICATE", "DEDUPLICATE cannot be specified when optimizing table of type"),
            ("PARTITION tuple() FINAL", "Partition cannot be specified when optimizing table of type"),
        ]:
            with pytest.raises(QueryRuntimeException) as exc_info:
                node1.query(
                    f"OPTIMIZE TABLE {table_ref} {modifiers}",
                    settings={"allow_experimental_iceberg_compaction": 1, **extra_settings},
                )
            error = str(exc_info.value)
            assert message in error, error
            assert "NOT_IMPLEMENTED" in error, error

    assert catalog_state() == state_before
    assert node1.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL") == rows_before


def test_optimize_manifest_with_catalog(started_cluster):
    # OPTIMIZE TABLE ... MANIFEST on a catalog-managed table must consolidate the per-insert manifests
    # and commit the new snapshot back through the catalog, without changing the data.
    node = started_cluster.instances["node1"]

    test_ref = f"test_optimize_manifest_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    # Unpartitioned table, so every per-insert data manifest can consolidate into a single one.
    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    # Several separate inserts -> several snapshots, each adding its own data manifest.
    num_inserts = 5
    for i in range(num_inserts):
        node.query(
            f"INSERT INTO {table_ref} VALUES (NULL, 'sym{i}', {100 + i}, {200 + i}, tuple('bot'));",
            settings=write_settings,
        )

    def current_snapshot_id():
        # Read the current snapshot from the catalog's metadata.json (avoids parsing the manifest-list
        # Avro, which pyiceberg rejects because ClickHouse omits field-ids there).
        table = catalog.load_table(f"{root_namespace}.{table_name}")
        assert table.current_snapshot() is not None, "expected a current snapshot after inserts"
        return table.metadata.current_snapshot_id

    snapshot_id_before = current_snapshot_id()
    rows_before = node.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL")

    node.query(
        f"OPTIMIZE TABLE {table_ref} MANIFEST",
        settings={
            "allow_experimental_iceberg_compaction": 1,
            "iceberg_manifest_min_count_to_compact": 2,
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    # The compaction must commit a new (replace) snapshot back through the catalog.
    assert current_snapshot_id() != snapshot_id_before, (
        "OPTIMIZE TABLE ... MANIFEST did not commit a new snapshot through the catalog"
    )

    # The metadata-only rewrite must not change the data.
    rows_after = node.query(f"SELECT symbol, bid, ask FROM {table_ref} ORDER BY ALL")
    assert rows_after == rows_before


MERGE_MANIFESTS_SCHEMA = Schema(
    NestedField(field_id=1, name="p", field_type=LongType(), required=False),
    NestedField(field_id=2, name="v", field_type=LongType(), required=False),
)
MERGE_MANIFESTS_PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="p")
)
MERGE_MANIFESTS_SETTINGS = {
    "allow_insert_into_iceberg": 1,
    "write_full_path_in_iceberg_metadata": 1,
    "iceberg_insert_merge_manifests": 1,
    "iceberg_insert_manifest_min_count_to_merge": 3,
}


def create_merge_manifests_table(started_cluster, node, test_ref):
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    catalog.create_table(
        identifier=f"{root_namespace}.{table_name}",
        schema=MERGE_MANIFESTS_SCHEMA,
        location=f"s3://warehouse-rest/{table_name}",
        partition_spec=MERGE_MANIFESTS_PARTITION_SPEC,
    )
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    return catalog, f"{root_namespace}.{table_name}", f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"


def read_s3_avro(minio_client, path):
    assert path.startswith("s3://"), path
    bucket, key = path[len("s3://") :].split("/", 1)
    return list(DataFileReader(io.BytesIO(_get_s3_object_bytes(minio_client, bucket, key)), DatumReader()))


def catalog_current_manifest_list(started_cluster, catalog, identifier):
    """The current snapshot id the catalog points to and the entries of its manifest list."""
    table = catalog.load_table(identifier)
    snapshot = table.current_snapshot()
    return snapshot.snapshot_id, read_s3_avro(started_cluster.minio_client, snapshot.manifest_list)


def test_insert_merge_manifests_with_catalog(started_cluster):
    node = started_cluster.instances["node1"]
    catalog, identifier, table_ref = create_merge_manifests_table(
        started_cluster, node, f"test_insert_merge_manifests_{uuid.uuid4()}"
    )

    node.query(f"INSERT INTO {table_ref} VALUES (1, 1)", settings=MERGE_MANIFESTS_SETTINGS)
    node.query(f"INSERT INTO {table_ref} VALUES (1, 2)", settings=MERGE_MANIFESTS_SETTINGS)
    snapshot_before_merge, manifest_list = catalog_current_manifest_list(started_cluster, catalog, identifier)
    assert len(manifest_list) == 2

    # The third insert merges the two manifests of the partition into its own one and commits it through the catalog.
    node.query(f"INSERT INTO {table_ref} VALUES (1, 3)", settings=MERGE_MANIFESTS_SETTINGS)
    snapshot_after_merge, manifest_list = catalog_current_manifest_list(started_cluster, catalog, identifier)
    assert snapshot_after_merge != snapshot_before_merge
    assert len(manifest_list) == 1
    merged = manifest_list[0]
    assert (merged["added_files_count"], merged["existing_files_count"]) == (1, 2)

    # The merged manifest is written with full paths, so other engines find the data files through the catalog.
    entries = read_s3_avro(started_cluster.minio_client, merged["manifest_path"])
    assert sorted(e["status"] for e in entries) == [0, 0, 1]
    assert all(e["data_file"]["file_path"].startswith("s3://warehouse-rest/") for e in entries)

    assert node.query(f"SELECT v FROM {table_ref} ORDER BY v") == "1\n2\n3\n"
    # The snapshot before the merge still reads its own manifests.
    assert (
        node.query(
            f"SELECT v FROM {table_ref} ORDER BY v",
            settings={"iceberg_snapshot_id": snapshot_before_merge},
        )
        == "1\n2\n"
    )


def test_insert_merge_manifests_catalog_commit_conflict(started_cluster):
    # An insert that merged the manifests of a stale parent is refused by the catalog and plans the merge again.
    node = started_cluster.instances["node1"]
    catalog, identifier, table_ref = create_merge_manifests_table(
        started_cluster, node, f"test_merge_manifests_conflict_{uuid.uuid4()}"
    )

    node.query(f"INSERT INTO {table_ref} VALUES (1, 1)", settings=MERGE_MANIFESTS_SETTINGS)
    node.query(f"INSERT INTO {table_ref} VALUES (1, 2)", settings=MERGE_MANIFESTS_SETTINGS)

    failpoint = "iceberg_writes_pause_before_commit"
    node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        paused_insert = executor.submit(
            node.query, f"INSERT INTO {table_ref} VALUES (1, 3)", settings=MERGE_MANIFESTS_SETTINGS, timeout=120
        )
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        node.query(
            f"INSERT INTO {table_ref} VALUES (1, 4)",
            settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        paused_insert.result(timeout=120)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        executor.shutdown(wait=True)

    # The retry merged the manifest of the winning insert too, and every manifest it references exists.
    _, manifest_list = catalog_current_manifest_list(started_cluster, catalog, identifier)
    assert len(manifest_list) == 1
    assert (manifest_list[0]["added_files_count"], manifest_list[0]["existing_files_count"]) == (1, 3)
    assert len(read_s3_avro(started_cluster.minio_client, manifest_list[0]["manifest_path"])) == 4

    node.query("SYSTEM DROP ICEBERG METADATA CACHE")
    assert node.query(f"SELECT v FROM {table_ref} ORDER BY v") == "1\n2\n3\n4\n"


def test_remove_orphan_files_with_catalog(started_cluster):
    # On a catalog-managed table, reachability for remove_orphan_files is rooted at the
    # metadata file the catalog has committed. A metadata file that merely sits at a higher
    # version number in storage is not the table state, so the objects of the committed
    # snapshots must survive while that file is itself collected as an orphan.
    node = started_cluster.instances["node1"]

    test_ref = f"test_orphan_with_catalog_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int)")

    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    # Several inserts, so the committed state spans several snapshots and several data files.
    for value in (1, 2, 3):
        node.query(f"INSERT INTO {table_ref} VALUES ({value});", settings=write_settings)

    catalog = load_catalog_impl(started_cluster)
    committed_location = catalog.load_table(f"{root_namespace}.{table_name}").metadata_location
    bucket = "warehouse-rest"
    assert committed_location.startswith(f"s3://{bucket}/"), committed_location
    committed_key = committed_location[len(f"s3://{bucket}/"):]

    def metadata_versions():
        # Version numbers of the vN / NNNNN-<uuid> metadata files present in storage,
        # mapped to their object keys.
        out = {}
        prefix = f"{table_name}/metadata/"
        for name in list_s3_objects(started_cluster.minio_client, bucket, prefix):
            if not name.endswith(".metadata.json"):
                continue
            match = re.match(r"v?(\d+)[.-]", name)
            if match:
                out[int(match.group(1))] = prefix + name
        return out

    versions = metadata_versions()
    committed_version = max(v for v, key in versions.items() if key == committed_key)
    assert committed_version == max(versions), (
        f"expected the catalog pointer to be the highest version in storage before the "
        f"divergence, got v{committed_version} of {sorted(versions)}"
    )

    earlier_version = min(v for v in versions if v < committed_version)
    stale_content = _get_s3_object_bytes(
        started_cluster.minio_client, bucket, versions[earlier_version]
    )
    uncommitted_key = (
        f"{table_name}/metadata/{committed_version + 1:05d}-{uuid.uuid4()}.metadata.json"
    )
    # A well-formed metadata file that no catalog pointer names, holding an earlier state of
    # this table: what a writer that built metadata from a stale base and never committed it
    # to the catalog leaves behind. Resolving by storage version picks it, and it does not
    # reference the objects the later commits added.
    _put_s3_object_bytes(started_cluster.minio_client, bucket, uncommitted_key, stale_content)

    def data_files():
        return sorted(
            name for name in list_s3_objects(
                started_cluster.minio_client, bucket, f"{table_name}/"
            )
            if name.startswith("data/") and name.endswith(".parquet")
        )

    data_before = data_files()
    assert len(data_before) >= 3, data_before
    rows_before = node.query(f"SELECT x FROM {table_ref} ORDER BY x")
    assert rows_before == "1\n2\n3\n", rows_before

    time.sleep(2)
    # older_than is pinned to now: the default age window spares every fresh object, so an
    # unpinned run would pass on any binary.
    node.query(
        f"ALTER TABLE {table_ref} EXECUTE remove_orphan_files("
        f"older_than = '{time.strftime('%Y-%m-%d %H:%M:%S')}');",
        settings={
            "allow_insert_into_iceberg": 1,
            "allow_iceberg_remove_orphan_files": 1,
            "iceberg_orphan_files_min_retention_seconds": 0,
        },
    )

    assert data_files() == data_before, (
        "remove_orphan_files deleted data files of snapshots the catalog has committed.\n"
        f"  Before: {data_before}\n  After:  {data_files()}"
    )
    assert node.query(f"SELECT x FROM {table_ref} ORDER BY x") == rows_before
    assert committed_key in metadata_versions().values(), (
        f"remove_orphan_files deleted {committed_key}, the metadata file the catalog points at"
    )
    # The oracle is file existence plus a data read, and this arm keeps it honest: a binary
    # that simply stopped deleting would satisfy every assertion above.
    remaining = list_s3_objects(started_cluster.minio_client, bucket, f"{table_name}/")
    assert uncommitted_key[len(table_name) + 1:] not in remaining, (
        f"the uncommitted {uncommitted_key} is an orphan relative to the committed state "
        "and should have been deleted"
    )


def test_expire_snapshots_with_catalog(started_cluster):
    # A REST catalog writes the table metadata itself, so expire_snapshots commits the removal of
    # the snapshots to it (`remove-snapshots`) and then deletes the files only they referenced.
    node = started_cluster.instances["node1"]

    test_ref = f"test_expire_snapshots_with_catalog_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int)")

    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    for value in (1, 2, 3):
        node.query(f"INSERT INTO {table_ref} VALUES ({value});", settings=write_settings)

    catalog = load_catalog_impl(started_cluster)
    bucket = "warehouse-rest"

    def committed_snapshots():
        return catalog.load_table(f"{root_namespace}.{table_name}").metadata.snapshots

    def object_exists(location):
        assert location.startswith(f"s3://{bucket}/"), location
        key = location[len(f"s3://{bucket}/"):]
        prefix, name = key.rsplit("/", 1)
        return name in list_s3_objects(started_cluster.minio_client, bucket, prefix + "/")

    snapshots = committed_snapshots()
    assert len(snapshots) == 3, snapshots
    expired, retained = snapshots[:2], snapshots[2]
    assert all(object_exists(snapshot.manifest_list) for snapshot in snapshots)

    node.query(
        f"ALTER TABLE {table_ref} EXECUTE expire_snapshots("
        f"snapshot_ids = [{expired[0].snapshot_id}, {expired[1].snapshot_id}]);",
        settings={"allow_insert_into_iceberg": 1, "allow_expire_snapshots": 1},
    )

    assert [snapshot.snapshot_id for snapshot in committed_snapshots()] == [retained.snapshot_id]
    for snapshot in expired:
        assert not object_exists(snapshot.manifest_list), (
            f"the manifest list of the expired snapshot {snapshot.snapshot_id} was not deleted"
        )
    assert object_exists(retained.manifest_list)
    assert node.query(f"SELECT x FROM {table_ref} ORDER BY x") == "1\n2\n3\n"

    # The retention policy path: with `retain_last = 1` only the current snapshot is kept.
    node.query(f"INSERT INTO {table_ref} VALUES (4);", settings=write_settings)
    assert len(committed_snapshots()) == 2
    node.query(
        f"ALTER TABLE {table_ref} EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1);",
        settings={"allow_insert_into_iceberg": 1, "allow_expire_snapshots": 1},
    )
    snapshots = committed_snapshots()
    assert len(snapshots) == 1 and snapshots[0].snapshot_id != retained.snapshot_id, snapshots
    assert not object_exists(retained.manifest_list)
    assert node.query(f"SELECT x FROM {table_ref} ORDER BY x") == "1\n2\n3\n4\n"


def test_expire_snapshots_with_catalog_requires_grant(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_expire_snapshots_grant_{uuid.uuid4().hex}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    user = f"{test_ref}_user"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int)")
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    node.query(
        f"INSERT INTO {table_ref} VALUES (1);",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    node.query(f"CREATE USER {user}")
    node.query(f"GRANT SELECT ON {table_ref} TO {user}")
    try:
        assert node.query(f"SELECT x FROM {table_ref}", user=user) == "1\n"

        expire_query = f"ALTER TABLE {table_ref} EXECUTE expire_snapshots(dry_run = 1);"
        settings = {
            "allow_insert_into_iceberg": 1,
            "allow_experimental_expire_snapshots": 1,
            "allow_iceberg_remove_orphan_files": 1,
        }
        orphan_query = f"ALTER TABLE {table_ref} EXECUTE remove_orphan_files(dry_run = 1)"
        for query in (expire_query, orphan_query):
            error = node.query_and_get_error(query, settings=settings, user=user)
            assert "ACCESS_DENIED" in error, error

        node.query(f"GRANT ALTER TABLE EXECUTE ON {CATALOG_NAME}.* TO {user}")
        node.query(expire_query, settings=settings, user=user)
        node.query(orphan_query, settings=settings, user=user)
    finally:
        node.query(f"DROP USER {user}")

    assert node.query(f"SELECT x FROM {table_ref}") == "1\n"


@pytest.mark.parametrize(
    "fields_to_remove",
    [
        ["snapshots"],
        ["metadata-log"],
        ["snapshot-log"],
        # `refs` is likewise optional (an object, not an array): e.g. empty-table metadata
        # created by external engines may omit it entirely.
        ["refs"],
        ["refs", "snapshots", "metadata-log", "snapshot-log"],
    ],
)
def test_insert_into_table_without_optional_metadata_arrays(started_cluster, fields_to_remove):
    # The Iceberg spec marks snapshots / metadata-log / snapshot-log as optional, so external
    # engines may create empty-table metadata that omits any of them. Inserting into such a table
    # must still succeed instead of aborting in the metadata write path.
    node = started_cluster.instances["node1"]

    test_ref = f"test_insert_no_optional_arrays_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)

    iceberg_table = catalog.load_table(f"{root_namespace}.{table_name}")
    assert iceberg_table.metadata_location.startswith("s3://")
    metadata_bucket, metadata_key = iceberg_table.metadata_location[len("s3://"):].split("/", 1)
    metadata = json.loads(get_file_contents(started_cluster.minio_client, metadata_bucket, metadata_key))
    for field in fields_to_remove:
        metadata.pop(field, None)
    metadata_bytes = json.dumps(metadata).encode()
    started_cluster.minio_client.put_object(
        metadata_bucket,
        metadata_key,
        io.BytesIO(metadata_bytes),
        len(metadata_bytes),
        content_type="application/json",
    )

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'));",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "\\N\tAAPL\t193.24\t193.31\t('bot')\n"


def _get_s3_object_bytes(minio_client, bucket, key):
    response = minio_client.get_object(bucket, key)
    data = b""
    for chunk in response.stream():
        data += chunk
    return data


def _put_s3_object_bytes(minio_client, bucket, key, data):
    minio_client.put_object(bucket, key, io.BytesIO(data), len(data))


def _rewrite_avro_without_fields(raw_avro, fields_to_drop, nested_fields_to_drop=None):
    nested_fields_to_drop = nested_fields_to_drop or {}
    reader = DataFileReader(io.BytesIO(raw_avro), DatumReader())
    schema = json.loads(reader.meta["avro.schema"].decode())
    codec = reader.meta.get("avro.codec", b"null").decode()
    user_meta = {k: v for k, v in reader.meta.items() if not k.startswith("avro.")}
    records = list(reader)
    reader.close()

    assert user_meta["format-version"] == b"2"
    assert set(fields_to_drop).issubset({f["name"] for f in schema["fields"]})

    schema["fields"] = [f for f in schema["fields"] if f["name"] not in fields_to_drop]
    for field in schema["fields"]:
        if field["name"] in nested_fields_to_drop:
            dropped = nested_fields_to_drop[field["name"]]
            assert set(dropped).issubset({f["name"] for f in field["type"]["fields"]})
            field["type"]["fields"] = [f for f in field["type"]["fields"] if f["name"] not in dropped]

    for record in records:
        for name in fields_to_drop:
            del record[name]
        for name, dropped in nested_fields_to_drop.items():
            for nested_name in dropped:
                del record[name][nested_name]

    out = io.BytesIO()
    writer = DataFileWriter(out, DatumWriter(), avro_schema.parse(json.dumps(schema)), codec=codec)
    for key, value in user_meta.items():
        writer.set_meta(key, value)
    for record in records:
        writer.append(record)
    writer.flush()
    return out.getvalue()


def _rewrite_s3_avro_without_fields(minio_client, path, fields_to_drop, nested_fields_to_drop=None):
    assert path.startswith("s3://")
    bucket, key = path[len("s3://") :].split("/", 1)
    raw_avro = _get_s3_object_bytes(minio_client, bucket, key)
    rewritten = _rewrite_avro_without_fields(raw_avro, fields_to_drop, nested_fields_to_drop)
    _put_s3_object_bytes(minio_client, bucket, key, rewritten)


@pytest.mark.parametrize("rewrite_manifest_list", [False, True])
def test_select_manifest_without_sequence_number(started_cluster, rewrite_manifest_list):
    node = started_cluster.instances["node1"]

    test_ref = f"test_manifest_without_sequence_number_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_table(catalog, root_namespace, table_name)

    num_rows = 10
    table = catalog.load_table(f"{root_namespace}.{table_name}")
    table.append(pa.Table.from_pylist([generate_record() for _ in range(num_rows)]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    assert num_rows == int(node.query(f"SELECT count() FROM (SELECT * FROM {table_ref})"))

    snapshot = catalog.load_table(f"{root_namespace}.{table_name}").current_snapshot()
    manifests = snapshot.manifests(table.io)
    assert len(manifests) > 0

    for manifest in manifests:
        _rewrite_s3_avro_without_fields(
            started_cluster.minio_client,
            manifest.manifest_path,
            ["sequence_number", "file_sequence_number"],
            {"data_file": ["content"]},
        )

    if rewrite_manifest_list:
        _rewrite_s3_avro_without_fields(
            started_cluster.minio_client,
            snapshot.manifest_list,
            ["sequence_number", "min_sequence_number", "content"],
        )

    node.query("SYSTEM DROP ICEBERG METADATA CACHE")

    assert num_rows == int(node.query(f"SELECT count() FROM (SELECT * FROM {table_ref})"))
    assert num_rows == int(node.query(f"SELECT count() FROM {table_ref} WHERE symbol = 'kek'"))


@pytest.mark.parametrize("rewrite_manifest_list", [False, True])
def test_select_manifest_without_snapshot_id(started_cluster, rewrite_manifest_list):
    node = started_cluster.instances["node1"]

    test_ref = f"test_manifest_without_snapshot_id_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_table(catalog, root_namespace, table_name)

    num_rows = 10
    table = catalog.load_table(f"{root_namespace}.{table_name}")
    table.append(pa.Table.from_pylist([generate_record() for _ in range(num_rows)]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    assert num_rows == int(node.query(f"SELECT count() FROM (SELECT * FROM {table_ref})"))

    snapshot = catalog.load_table(f"{root_namespace}.{table_name}").current_snapshot()
    manifests = snapshot.manifests(table.io)
    assert len(manifests) > 0

    for manifest in manifests:
        _rewrite_s3_avro_without_fields(
            started_cluster.minio_client,
            manifest.manifest_path,
            ["snapshot_id", "sequence_number", "file_sequence_number"],
            {"data_file": ["content"]},
        )

    if rewrite_manifest_list:
        _rewrite_s3_avro_without_fields(
            started_cluster.minio_client,
            snapshot.manifest_list,
            ["sequence_number", "min_sequence_number", "content"],
        )

    node.query("SYSTEM DROP ICEBERG METADATA CACHE")

    assert num_rows == int(node.query(f"SELECT count() FROM (SELECT * FROM {table_ref})"))
    assert num_rows == int(node.query(f"SELECT count() FROM {table_ref} WHERE symbol = 'kek'"))
    files_of_table = (
        f"FROM system.iceberg_files WHERE database = '{CATALOG_NAME}' "
        f"AND table = '{root_namespace}.{table_name}' "
        "SETTINGS show_data_lake_catalogs_in_system_tables = 1"
    )
    assert str(snapshot.snapshot_id) == node.query(
        f"SELECT DISTINCT snapshot_id {files_of_table}"
    ).strip()
    # The data sequence number is inherited from the manifest list, which this run may have
    # stripped of its own sequence number; then there is nothing to inherit and 0 is correct.
    expected_sequence_number = 0 if rewrite_manifest_list else snapshot.sequence_number
    assert str(expected_sequence_number) == node.query(
        f"SELECT DISTINCT sequence_number {files_of_table}"
    ).strip()


def test_create(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")
    node.query(f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('AAPL');", settings={"allow_insert_into_iceberg": 1, 'write_full_path_in_iceberg_metadata': 1})
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"


def test_create_tables_under_same_namespace(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_tables_under_same_namespace_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"
    table_names = [f"{test_ref}_table_{i}" for i in range(10)]

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    # Create every table with its own query id so the per-query ProfileEvents can
    # be inspected below. The first CREATE creates the namespace; the other nine
    # observe it during the REST catalog's namespace lookup.
    create_query_ids = []
    for i, table_name in enumerate(table_names):
        query_id = f"{test_ref}_create_{i}"
        create_query_ids.append(query_id)
        node.query(
            f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String) "
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', "
            f"'{minio_access_key}', '{minio_secret_key}')",
            settings={
                "allow_experimental_database_iceberg": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
            query_id=query_id,
        )

    catalog = load_catalog_impl(started_cluster)
    tables = catalog.list_tables(root_namespace)
    listed_table_names = sorted([t[1] for t in tables])
    assert listed_table_names == sorted(table_names), f"Expected {sorted(table_names)}, got {listed_table_names}"
    assert len(tables) == 10
    node.query("SYSTEM FLUSH LOGS")
    # The first CREATE needs one additional request to create the namespace.
    # The following CREATEs must not spend `http_max_tries` attempts on an
    # already-existing namespace, so their request counts stay close to the
    # first CREATE's count.
    max_tries = int(
        node.query("SELECT value FROM system.settings WHERE name = 'http_max_tries'")
    )
    requests_sent = [
        int(
            node.query(
                f"SELECT ProfileEvents['ReadWriteBufferFromHTTPRequestsSent'] "
                f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            )
        )
        for query_id in create_query_ids
    ]
    assert requests_sent[0] > 0, (
        f"expected the HTTP requests to the REST catalog to be attributed to the CREATE query, "
        f"got {requests_sent}"
    )
    assert max(requests_sent) - min(requests_sent) < max_tries - 1, (
        f"the 409 'namespace already exists' response is being retried instead of being treated "
        f"as non-retriable: per-CREATE ReadWriteBufferFromHTTPRequestsSent counts {requests_sent} "
        f"vary by at least http_max_tries-1={max_tries - 1}"
    )


def test_create_namespace_conflict_is_not_retried(started_cluster):
    """The `409 Conflict` answer to "create namespace" must be consumed after a single attempt.

    `createNamespaceIfNotExists` looks the namespace up first and returns early when it is
    there, so on a spec-compliant catalog the conflicting "create" request only happens when
    a concurrent creator wins the race. The failpoint below skips that lookup, which is a
    deterministic stand-in for losing the race, and makes every `CREATE TABLE` after the
    first one hit the real `409`.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_namespace_conflict_is_not_retried_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    def create_table(table_name, query_id):
        node.query(
            f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String) "
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', "
            f"'{minio_access_key}', '{minio_secret_key}')",
            settings={
                "allow_experimental_database_iceberg": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
            query_id=query_id,
        )

    # Creates the namespace, then a control table whose namespace lookup succeeds.
    create_table(f"{test_ref}_table_0", f"{test_ref}_create_0")
    create_table(f"{test_ref}_table_1", f"{test_ref}_control")

    node.query("SYSTEM ENABLE FAILPOINT rest_catalog_skip_namespace_existence_check")
    try:
        # The namespace lookup is skipped, so this goes straight to `POST /namespaces` for a
        # namespace that already exists. The CREATE only succeeds if the `409` is consumed.
        create_table(f"{test_ref}_table_2", f"{test_ref}_conflict")
    finally:
        node.query("SYSTEM DISABLE FAILPOINT rest_catalog_skip_namespace_existence_check")

    catalog = load_catalog_impl(started_cluster)
    listed_table_names = sorted([t[1] for t in catalog.list_tables(root_namespace)])
    assert listed_table_names == [f"{test_ref}_table_{i}" for i in range(3)], listed_table_names

    node.query("SYSTEM FLUSH LOGS")
    max_tries = int(
        node.query("SELECT value FROM system.settings WHERE name = 'http_max_tries'")
    )

    def requests_sent(query_id):
        return int(
            node.query(
                f"SELECT ProfileEvents['ReadWriteBufferFromHTTPRequestsSent'] "
                f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            )
        )

    # The conflict handler is the only place logging this, and the namespace name is unique to
    # this test, so the line proves that the `409` was really answered and consumed once. Without
    # it the request counts below could stay within their bounds simply because the conflicting
    # `POST /namespaces` was never sent.
    conflicts_consumed = int(
        node.query(
            f"SELECT count() FROM system.text_log "
            f"WHERE message LIKE '%already exists, skipping creation%' AND value1 = '{root_namespace}'"
        )
    )
    assert conflicts_consumed == 1, (
        f"expected exactly one consumed 'namespace already exists' conflict for "
        f"'{root_namespace}', got {conflicts_consumed}"
    )

    control_requests = requests_sent(f"{test_ref}_control")
    conflict_requests = requests_sent(f"{test_ref}_conflict")
    assert control_requests > 0, (
        "expected the HTTP requests to the REST catalog to be attributed to the CREATE query"
    )
    # Both CREATEs send exactly one namespace request: the control one a `GET` that answers
    # `200`, the other a `POST` that answers `409`. So the expected difference is zero, and the
    # bounds below only leave room for an unrelated transient retry. Retrying the `409` would
    # add `http_max_tries - 1` requests on top of the control query.
    assert control_requests - 1 <= conflict_requests <= control_requests + 1, (
        f"the 409 'namespace already exists' response is not handled in a single attempt: "
        f"{conflict_requests} requests with the conflicting namespace creation against "
        f"{control_requests} without it, http_max_tries={max_tries}"
    )


def test_create_table_namespace_creation_error(started_cluster):
    """An unexpected failure of the "create namespace" request must abort CREATE TABLE.

    Only `HTTP 409 Conflict` means "the namespace is already there"; every other error
    leaves it unknown whether the namespace exists, so it must not be swallowed.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_table_namespace_creation_error_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_table"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    node.query("SYSTEM ENABLE FAILPOINT rest_catalog_create_namespace_http_error")
    try:
        error = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String) "
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', "
            f"'{minio_access_key}', '{minio_secret_key}')",
            settings={
                "allow_experimental_database_iceberg": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
        )
        assert "Injecting fault when creating namespace" in error, error
    finally:
        node.query("SYSTEM DISABLE FAILPOINT rest_catalog_create_namespace_http_error")

    # The namespace was not created behind the user's back.
    existing = [name for namespace in list_namespaces(started_cluster)["namespaces"] for name in namespace]
    assert root_namespace not in existing


@pytest.mark.parametrize("engine_clause", [" ENGINE = Iceberg", ""])
def test_create_without_engine_arguments(started_cluster, engine_clause):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_without_engine_arguments_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    # The catalog places the table in its own warehouse bucket, so the endpoint must not name a bucket.
    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME, additional_settings={"storage_endpoint": "http://minio1:9001"}
    )

    # A refused definition must not create the table in the catalog, so the corrected definition below succeeds.
    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String, vec Array(Float32) CODEC(Quantized('int8', 8))){engine_clause}",
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "enable_quantized_codec": 1,
        },
    )
    assert "ILLEGAL_COLUMN" in error, error
    assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '%{table_name}%'") == ""

    node.query(
        f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String){engine_clause}",
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "default_table_engine": "None",
        },
    )

    assert node.query(
        f"SHOW TABLES FROM {CATALOG_NAME} LIKE '%{table_name}%'"
    ) == f"{root_namespace}.{table_name}\n"

    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('AAPL');",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"

    catalog = load_catalog_impl(started_cluster)
    metadata_location = catalog.load_table(f"{root_namespace}.{table_name}").metadata_location
    assert f"/{root_namespace}/{table_name}/metadata/" in metadata_location, metadata_location

    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME, additional_settings={"storage_endpoint": "http://minio1:9001"}
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"


def test_create_without_engine_explicit_none_metadata_codec(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_without_engine_explicit_none_metadata_codec_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String)",
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "default_table_engine": "None",
            "iceberg_metadata_compression_method": "none",
        },
    )

    # An explicit `none` must reach the catalog, so that a catalog defaulting to gzip does not compress the metadata.
    catalog = load_catalog_impl(started_cluster)
    table = catalog.load_table(f"{root_namespace}.{table_name}")
    assert table.properties.get("write.metadata.compression-codec") == "none", table.properties
    assert not table.metadata_location.endswith(".gz.metadata.json"), table.metadata_location


def test_create_without_engine_inline_query_settings(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_without_engine_inline_query_settings_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    # Query settings in the `SETTINGS` clause apply to the create whatever the default table engine is.
    node.query(
        f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String) "
        "SETTINGS iceberg_metadata_compression_method = 'gzip'",
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "default_table_engine": "None",
        },
    )

    catalog = load_catalog_impl(started_cluster)
    table = catalog.load_table(f"{root_namespace}.{table_name}")
    assert table.properties.get("write.metadata.compression-codec") == "gzip", table.properties
    assert table.metadata_location.endswith(".gz.metadata.json"), table.metadata_location


@pytest.mark.parametrize("engine_clause", [" ENGINE = Iceberg", ""])
def test_create_requires_catalog_table_engine_grant(started_cluster, engine_clause):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_requires_catalog_table_engine_grant_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    user = f"user_{uuid.uuid4().hex}"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(f"CREATE USER {user}")
    try:
        node.query(f"GRANT CREATE TABLE ON {CATALOG_NAME}.* TO {user}")
        node.query(f"GRANT TABLE ENGINE ON MergeTree TO {user}")

        create_query = f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String){engine_clause}"
        settings = {"allow_experimental_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

        error = node.query_and_get_error(create_query, user=user, settings=settings)
        assert "ACCESS_DENIED" in error, error
        assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '%{table_name}%'") == ""

        node.query(f"GRANT READ, WRITE ON S3 TO {user}")
        node.query(create_query, user=user, settings=settings)
        assert node.query(
            f"SHOW TABLES FROM {CATALOG_NAME} LIKE '%{table_name}%'"
        ) == f"{root_namespace}.{table_name}\n"
    finally:
        node.query(f"DROP USER IF EXISTS {user}")


def test_iceberg_format_version_of_database(started_cluster):
    # The database sets the format version of its new tables unless `CREATE TABLE` sets it, whether the catalog or
    # the storage factory writes the first metadata file, and `ALTER DATABASE` changes it for the tables created after.
    node = started_cluster.instances["node1"]

    test_ref = f"test_iceberg_format_version_of_database_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"

    # The catalog places a table without engine arguments in its own warehouse bucket, so the endpoint must not name a bucket.
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"storage_endpoint": "http://minio1:9001", "iceberg_format_version": 1},
    )

    def create_at_catalog_location(table_name, table_settings=""):
        node.query(
            f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x Int32) ENGINE = IcebergS3 {table_settings}",
            settings={"allow_experimental_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
        )

    create_at_catalog_location(f"{test_ref}_catalog_location")
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, f"{test_ref}_engine_arguments", "(x Int32)")
    create_at_catalog_location(f"{test_ref}_query_setting", "SETTINGS iceberg_format_version = 2")
    node.query(f"ALTER DATABASE {CATALOG_NAME} MODIFY SETTING iceberg_format_version = 2")
    create_at_catalog_location(f"{test_ref}_after_alter")

    catalog = load_catalog_impl(started_cluster)
    format_versions = [
        catalog.load_table(f"{root_namespace}.{test_ref}_{suffix}").metadata.format_version
        for suffix in ["catalog_location", "engine_arguments", "query_setting", "after_alter"]
    ]
    assert format_versions == [1, 1, 2, 2], format_versions


def test_create_without_engine_arguments_namespace_location_not_a_uri(started_cluster):
    # Databricks reports `not_used` as the location of a schema with managed tables.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_namespace_location_not_a_uri_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace, properties={"location": "not_used"})
    assert catalog.load_namespace_properties(root_namespace)["location"] == "not_used"

    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME, additional_settings={"storage_endpoint": "http://minio1:9001"}
    )

    node.query(
        f"CREATE TABLE {table_ref} (x String) ENGINE = IcebergS3",
        settings={"allow_experimental_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    node.query(
        f"INSERT INTO {table_ref} VALUES ('AAPL')",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {table_ref}") == "AAPL\n"

    # The catalog chose the location.
    metadata_location = catalog.load_table(f"{root_namespace}.{table_name}").metadata_location
    assert f"/{root_namespace}/{table_name}/metadata/" in metadata_location, metadata_location


@pytest.mark.parametrize("namespace_exists", [False, True])
def test_create_without_engine_arguments_storage_mismatch(started_cluster, namespace_exists):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_without_engine_arguments_storage_mismatch_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    if namespace_exists:
        catalog.create_namespace(root_namespace)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    with pytest.raises(QueryRuntimeException) as exc:
        node.query(
            f"CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (x String) ENGINE = IcebergLocal",
            settings={"allow_experimental_database_iceberg": 1},
        )
    assert "while its table engine writes to Local" in str(exc.value), str(exc.value)
    assert (root_namespace,) in catalog.list_namespaces()


@pytest.mark.parametrize("explicit_location", [False, True])
def test_create_registers_full_location(started_cluster, explicit_location):
    # No `write_full_path_in_iceberg_metadata`: the catalog resolves the location with its own FileIO.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_registers_full_location_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    # The endpoint names no bucket, so a table placed by the catalog lands where the catalog puts it.
    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME, additional_settings={"storage_endpoint": "http://minio1:9001"}
    )
    engine = (
        f" ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')"
        if explicit_location
        else ""
    )
    node.query(f"CREATE TABLE {table_ref} (x String){engine}", settings={"allow_database_iceberg": 1})
    node.query(f"INSERT INTO {table_ref} VALUES ('AAPL');", settings={"allow_insert_into_iceberg": 1})
    assert node.query(f"SELECT * FROM {table_ref}") == "AAPL\n"

    table = load_catalog_impl(started_cluster).load_table(f"{root_namespace}.{table_name}")
    location = table.metadata.location
    assert location.startswith("s3://"), location
    manifest_list = table.current_snapshot().manifest_list
    assert manifest_list.startswith(location.rstrip("/") + "/metadata/"), manifest_list
    bucket, key = manifest_list[len("s3://"):].split("/", 1)
    prefix, name = key.rsplit("/", 1)
    assert name in list_s3_objects(started_cluster.minio_client, bucket, prefix + "/")


def test_create_without_engine_arguments_outside_catalog(started_cluster):
    node = started_cluster.instances["node1"]

    table_name = f"test_create_without_engine_arguments_outside_catalog_{uuid.uuid4().hex}"

    with pytest.raises(QueryRuntimeException) as exc:
        node.query(f"CREATE TABLE default.{table_name} (x String) ENGINE = IcebergS3")
    assert "requires 1 to" in str(exc.value), str(exc.value)


def test_create_gzip_metadata(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_gzip_metadata_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster,
        node,
        root_namespace,
        table_name,
        "(x String)",
        additional_settings={"iceberg_metadata_compression_method": "gzip"},
    )

    catalog = load_catalog_impl(started_cluster)
    metadata_location = catalog.load_table(
        f"{root_namespace}.{table_name}"
    ).metadata_location
    assert metadata_location.startswith(
        f"s3://warehouse-rest/{table_name}/metadata/"
    ), metadata_location

    metadata_objects = list_s3_objects(
        started_cluster.minio_client, "warehouse-rest", f"{table_name}/metadata/"
    )
    assert metadata_objects == [metadata_location.rsplit("/", 1)[1]], metadata_objects

    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('AAPL');",
        settings={
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "iceberg_metadata_compression_method": "gzip",
        },
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"

    # The REST server writes the first metadata file itself. It must receive the
    # `write.metadata.compression-codec` property so that it uses the spec `gz`
    # extension, and later ClickHouse writes must follow the same codec.
    catalog = load_catalog_impl(started_cluster)
    metadata_location = catalog.load_table(f"{root_namespace}.{table_name}").metadata_location
    metadata_bucket, metadata_key = metadata_location[len("s3://"):].split("/", 1)
    metadata_objects = list_s3_objects(
        started_cluster.minio_client, metadata_bucket, metadata_key.rsplit("/", 1)[0] + "/"
    )
    assert any(obj.endswith(".gz.metadata.json") for obj in metadata_objects), metadata_objects
    assert not any(obj.endswith(".gzip.metadata.json") for obj in metadata_objects), metadata_objects

    # Reopen through the catalog (fresh database) and confirm read still works.
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"


def test_rest_catalog_does_not_leave_orphan_metadata(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_rest_catalog_metadata_owner_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    bucket = "warehouse-rest"
    table_prefix = f"{table_name}/"
    metadata_prefix = f"{table_prefix}metadata/"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node, root_namespace, table_name, "(x String)"
    )

    metadata_objects = list_s3_objects(
        started_cluster.minio_client, bucket, metadata_prefix
    )
    assert len(metadata_objects) == 1, metadata_objects
    assert not metadata_objects[0].startswith("v1-"), metadata_objects

    node.query(
        f"INSERT INTO {table_ref} VALUES ('AAPL')",
        settings={
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    metadata_objects = list_s3_objects(
        started_cluster.minio_client, bucket, metadata_prefix
    )
    metadata_files = [
        name for name in metadata_objects if name.endswith(".metadata.json")
    ]
    assert len(metadata_files) == 2, metadata_objects
    assert not any(name.startswith("v") for name in metadata_files), metadata_objects

    node.query(
        f"DROP TABLE {table_ref} SETTINGS data_lake_delete_data_on_drop = 1"
    )

    create_clickhouse_iceberg_table(
        started_cluster, node, root_namespace, table_name, "(x String)"
    )
    assert len(
        list_s3_objects(started_cluster.minio_client, bucket, metadata_prefix)
    ) == 1


def test_create_writes_no_orphan_metadata(started_cluster):
    # The REST server writes the first metadata file on create. The client must not
    # prewrite `v1.metadata.json` next to it, or the table root keeps an orphan file.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_no_orphan_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")

    table = catalog.load_table(f"{root_namespace}.{table_name}")
    metadata_prefix = f"{table_name}/metadata/"
    metadata_objects = [
        f"s3://warehouse-rest/{metadata_prefix}{obj}"
        for obj in list_s3_objects(started_cluster.minio_client, "warehouse-rest", metadata_prefix)
    ]
    assert metadata_objects == [table.metadata_location], metadata_objects

    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('AAPL');",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "AAPL\n"


def test_create_in_fresh_multi_level_namespace(started_cluster):
    # No `create_namespace` here. The client must register the namespace itself, as a
    # list of levels, and must not store the table root as the namespace location.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_fresh_ns_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"
    namespace = f"{root_namespace}.sub"
    table_name = f"{test_ref}_table"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, table_name, "(x String)")

    assert (root_namespace, "sub") in catalog.list_namespaces((root_namespace,))
    assert catalog.list_tables(namespace) == [(root_namespace, "sub", table_name)]

    first_table = catalog.load_table(f"{namespace}.{table_name}")
    assert first_table.location() == f"s3://warehouse-rest/{table_name}"

    # A later table without an explicit location must not land inside the first table.
    second_table = catalog.create_table(
        identifier=f"{namespace}.{table_name}_second",
        schema=Schema(NestedField(field_id=1, name="x", field_type=StringType(), required=False)),
    )
    assert not second_table.location().startswith(first_table.location()), second_table.location()

    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{namespace}.{table_name}` VALUES ('AAPL');",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{namespace}.{table_name}`") == "AAPL\n"


def test_drop_table(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")
    assert len(catalog.list_tables(root_namespace)) == 1

    drop_clickhouse_iceberg_table(node, root_namespace, table_name + "some_strange_non_exists_suffix", True)
    assert len(catalog.list_tables(root_namespace)) == 1

    drop_clickhouse_iceberg_table(node, root_namespace, table_name)
    assert len(catalog.list_tables(root_namespace)) == 0


def test_drop_table_in_multi_level_namespace(started_cluster):
    # The DropTable URL must carry the catalog prefix and encode the namespace levels.
    node = started_cluster.instances["node1"]

    test_ref = f"test_drop_multi_level_{uuid.uuid4()}"
    namespace = f"{test_ref}_namespace.sub"
    table_name = f"{test_ref}_table"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, table_name, "(x String)")
    assert catalog.table_exists(f"{namespace}.{table_name}")

    drop_clickhouse_iceberg_table(node, namespace, table_name)
    assert not catalog.table_exists(f"{namespace}.{table_name}")
    assert catalog.list_tables(namespace) == []


def test_drop_table_rejects_non_canonical_name(started_cluster):
    # A raw `#` or `?` would cut the request path, so a grant on `<table>#suffix` must not drop `<table>`.
    node = started_cluster.instances["node1"]

    test_ref = f"test_drop_non_canonical_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    user = f"user_{uuid.uuid4().hex}"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")

    node.query(f"CREATE USER {user}")
    try:
        for suffix in ["#suffix", "?suffix"]:
            name = f"{CATALOG_NAME}.`{root_namespace}.{table_name}{suffix}`"
            node.query(f"GRANT DROP TABLE ON {name} TO {user}")
            for if_exists in ["", "IF EXISTS "]:
                error = node.query_and_get_error(f"DROP TABLE {if_exists}{name}", user=user)
                assert "BAD_ARGUMENTS" in error, error
        assert catalog.table_exists(f"{root_namespace}.{table_name}")
    finally:
        node.query(f"DROP USER IF EXISTS {user}")


def test_drop_table_rejects_unit_separator_in_namespace(started_cluster):
    # A literal 0x1F encodes like the level separator, so a grant on `a<0x1F>b.<table>` must not drop `a.b.<table>`.
    node = started_cluster.instances["node1"]

    test_ref = f"test_drop_unit_separator_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    namespace = f"{test_ref}_namespace.sub"
    user = f"user_{uuid.uuid4().hex}"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, table_name, "(x String)")

    node.query(f"CREATE USER {user}")
    try:
        alias = namespace.replace(".", "\\x1F")
        name = f"{CATALOG_NAME}.`{alias}.{table_name}`"
        node.query(f"GRANT DROP TABLE ON {name} TO {user}")
        for if_exists in ["", "IF EXISTS "]:
            error = node.query_and_get_error(f"DROP TABLE {if_exists}{name}", user=user)
            assert "BAD_ARGUMENTS" in error, error
        assert catalog.table_exists(f"{namespace}.{table_name}")
    finally:
        node.query(f"DROP USER IF EXISTS {user}")


def test_drop_table_purge(started_cluster):
    # DROP asks the catalog to purge the table's files only with `iceberg_delete_data_on_drop`,
    # which node2's default profile enables.
    catalog = load_catalog_impl(started_cluster)

    def data_files(table_name):
        return sorted(
            name
            for name in list_s3_objects(started_cluster.minio_client, "warehouse-rest", f"{table_name}/")
            if name.endswith(".parquet")
        )

    for node_name, purge in (("node2", True), ("node1", False)):
        node = started_cluster.instances[node_name]
        test_ref = f"test_drop_table_purge_{uuid.uuid4()}"
        table_name = f"{test_ref}_table"
        root_namespace = f"{test_ref}_namespace"

        create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
        create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int)")
        node.query(
            f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES (1)",
            settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
        )

        files = data_files(table_name)
        assert files
        drop_clickhouse_iceberg_table(node, root_namespace, table_name)
        assert not catalog.table_exists(f"{root_namespace}.{table_name}")
        assert data_files(table_name) == ([] if purge else files)
        node.wait_for_log_line(rf"tables/{table_name}\?purgeRequested={str(purge).lower()}")


def test_drop_table_purge_query_setting(started_cluster):
    # node1 has `iceberg_delete_data_on_drop` disabled in its profile.
    node = started_cluster.instances["node1"]

    for purge in (False, True):
        test_ref = f"test_drop_table_purge_query_setting_{uuid.uuid4()}"
        table_name = f"{test_ref}_table"
        root_namespace = f"{test_ref}_namespace"

        create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
        create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x Int)")
        node.query(
            f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES (1)",
            settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
        )
        files = list_s3_objects(started_cluster.minio_client, "warehouse-rest", f"{table_name}/")
        assert files

        node.query(
            f"DROP TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}`",
            settings={"iceberg_delete_data_on_drop": int(purge)},
        )
        assert list_s3_objects(started_cluster.minio_client, "warehouse-rest", f"{table_name}/") == ([] if purge else files)


def test_drop_table_keeps_table_at_same_location(started_cluster):
    # Dropping a catalog table must not delete the files of another table at the same location.
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_drop_table_keeps_table_at_same_location_{uuid.uuid4()}"
    namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_table"
    table_name_2 = f"{test_ref}_table_2"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    for name, symbol in ((table_name, "aaa"), (table_name_2, "bbb")):
        table = catalog.create_table(
            identifier=f"{namespace}.{name}",
            schema=DEFAULT_SCHEMA,
            location=f"s3://warehouse-rest/{test_ref}",
            partition_spec=DEFAULT_PARTITION_SPEC,
            sort_order=DEFAULT_SORT_ORDER,
        )
        table.append(pa.Table.from_pylist([{**generate_record(), "symbol": symbol} for _ in range(3)]))

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)

    # With parallel replicas the table is a cluster storage, which loads its metadata before the drop.
    node1.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace}.{table_name}`",
        settings={
            "iceberg_delete_data_on_drop": 1,
            "parallel_replicas_for_cluster_engines": 1,
            "enable_parallel_replicas": 2,
            "cluster_for_parallel_replicas": "cluster_simple",
        },
    )
    assert not catalog.table_exists(f"{namespace}.{table_name}")
    assert node1.query(f"SELECT symbol FROM {CATALOG_NAME}.`{namespace}.{table_name_2}`") == "bbb\nbbb\nbbb\n"


def test_create_table_order_by(started_cluster):
    # `ORDER BY` must reach the catalog as the table's write order.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_order_by_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_table"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"""
CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (id Int64, name String)
ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')
ORDER BY (id, name)
        """,
        settings={"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    sort_fields = catalog.load_table(f"{root_namespace}.{table_name}").sort_order().fields
    assert [field.source_id for field in sort_fields] == [1, 2], sort_fields
    assert all(isinstance(field.transform, IdentityTransform) for field in sort_fields), sort_fields


def test_create_table_order_by_empty_tuple(started_cluster):
    # `ORDER BY tuple()` is the unsorted order: Java Iceberg must accept it, through the catalog and from storage.
    node = started_cluster.instances["node1"]

    test_ref = f"test_create_table_order_by_empty_tuple_{uuid.uuid4()}"
    root_namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_table"
    plain_table = f"{test_ref}_plain"

    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"""
CREATE TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` (id Int64)
ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')
ORDER BY tuple()
        """,
        settings={"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert catalog.load_table(f"{root_namespace}.{table_name}").sort_order().is_unsorted

    node.query(
        f"""
CREATE TABLE `{plain_table}` (id Int64)
ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{plain_table}/', '{minio_access_key}', '{minio_secret_key}')
ORDER BY tuple()
        """,
        settings={"write_full_path_in_iceberg_metadata": 1},
    )
    registered = catalog.register_table(
        f"{root_namespace}.{plain_table}", 
        f"s3://warehouse-rest/{plain_table}/metadata/v1.metadata.json"
    )
    assert registered.sort_order().is_unsorted
    node.query(f"DROP TABLE `{plain_table}`")
    

def test_table_with_slash(started_cluster):
    node = started_cluster.instances["node1"]

    # pyiceberg at current moment (version 0.9.1) has a bug with table names with slashes
    # see https://github.com/apache/iceberg-python/issues/2462
    # so we need to encode it manually
    table_raw_suffix = "table/foo"
    table_encoded_suffix = "table%2Ffoo"

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_{table_raw_suffix}"
    table_encoded_name = f"{test_ref}_{table_encoded_suffix}"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)

    create_table(catalog, root_namespace, table_name, DEFAULT_SCHEMA, PartitionSpec(), DEFAULT_SORT_ORDER)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_encoded_name}` VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'));", settings={"allow_insert_into_iceberg": 1, 'write_full_path_in_iceberg_metadata': 1})
    assert node.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_encoded_name}`") == "\\N\tAAPL\t193.24\t193.31\t('bot')\n"


def test_native_create_table_with_slash(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_native_create_slash_{uuid.uuid4().hex}"
    table_encoded_name = f"{test_ref}_table%2Ffoo"
    root_namespace = f"{test_ref}_namespace"
    qualified = f"{CATALOG_NAME}.`{root_namespace}.{table_encoded_name}`"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"CREATE TABLE {qualified} (x String)",
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
            "default_table_engine": "None",
        },
    )
    assert node.query(
        f"SHOW TABLES FROM {CATALOG_NAME} LIKE '{root_namespace}.%'"
    ) == f"{root_namespace}.{table_encoded_name}\n"

    node.query(
        f"INSERT INTO {qualified} VALUES ('AAPL')",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    assert node.query(f"SELECT * FROM {qualified}") == "AAPL\n"

    node.query(f"DROP TABLE {qualified}")
    assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '{root_namespace}.%'") == ""


def test_cluster_select(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_list_tables_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    load_catalog_impl(started_cluster)
    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node1, root_namespace, table_name, "(x String)")
    node1.query(f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('pablo');", settings={"allow_insert_into_iceberg": 1, 'write_full_path_in_iceberg_metadata': 1})

    query_id = uuid.uuid4().hex
    assert node1.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}` SETTINGS parallel_replicas_for_cluster_engines=1, enable_parallel_replicas=2, cluster_for_parallel_replicas='cluster_simple'", query_id=query_id) == 'pablo\n'

    node1.query("SYSTEM FLUSH LOGS system.query_log")
    node2.query("SYSTEM FLUSH LOGS system.query_log")

    assert node1.query(f"SELECT Settings['parallel_replicas_for_cluster_engines'] AS parallel_replicas_for_cluster_engines FROM system.query_log WHERE query_id = '{query_id}' LIMIT 1;") == '1\n'

    for replica in [node1, node2]:
        cluster_secondary_queries = (
            replica.query(
                """
                SELECT query, type, is_initial_query, read_rows, read_bytes FROM system.query_log
                WHERE
                    type = 'QueryStart' AND
                    positionCaseInsensitive(query, 's3Cluster') != 0 AND
                    position(query, 'system.query_log') = 0 AND
                    NOT is_initial_query
            """
            )
            .strip()
            .split("\n")
        )
        assert len(cluster_secondary_queries) == 1

    assert node2.query(f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`", settings={"parallel_replicas_for_cluster_engines": 1, "enable_parallel_replicas": 2, "cluster_for_parallel_replicas": "cluster_simple"}) == 'pablo\n'


def test_on_cluster_ddl_rejected_for_datalake_catalog(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_on_cluster_ban_{uuid.uuid4().hex}"
    table_name = f"{test_ref}_table"
    namespace = f"{test_ref}_namespace"
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    engine = (
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', "
        f"'{minio_access_key}', '{minio_secret_key}')"
    )
    ddl_settings = {
        "allow_experimental_database_iceberg": 1,
        "allow_database_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        "distributed_ddl_output_mode": "throw",
    }

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    err = node1.query_and_get_error(
        f"CREATE TABLE {qualified} ON CLUSTER cluster_simple (x String) {engine}",
        settings=ddl_settings,
    )
    assert "ON CLUSTER is not supported for DataLakeCatalog" in err, err

    err = node1.query_and_get_error(
        f"DROP DATABASE {CATALOG_NAME} ON CLUSTER cluster_simple",
        settings={"distributed_ddl_output_mode": "throw"},
    )
    assert "ON CLUSTER is not supported for DataLakeCatalog" in err, err
    assert node1.query(f"EXISTS DATABASE {CATALOG_NAME}") == "1\n"
    assert node2.query(f"EXISTS DATABASE {CATALOG_NAME}") == "1\n"

    node2.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")
    try:
        # The initiator node2 has no catalog database. Check the status of the worker on node1, which has it,
        # so that an error of node2 or a failure before the dispatch cannot pass for the rejection.
        status = node2.query(
            f"CREATE TABLE {qualified} ON CLUSTER cluster_simple (x String) {engine}",
            settings={**ddl_settings, "distributed_ddl_output_mode": "never_throw"},
        )
        host_errors = {
            fields[0]: fields[3]
            for fields in (line.split("\t") for line in status.strip().split("\n"))
        }
        assert "node1" in host_errors, status
        assert (
            "ON CLUSTER is not supported for DataLakeCatalog" in host_errors["node1"]
        ), status

        catalog = load_catalog_impl(started_cluster)
        existing_namespaces = {".".join(ns) for ns in catalog.list_namespaces()}
        if namespace in existing_namespaces:
            tables = {ident[-1] for ident in catalog.list_tables(namespace)}
            assert table_name not in tables, f"table must not have been created in the shared catalog: {tables}"
    finally:
        create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)

    # The initiator has no local catalog database, so only the worker on node2 can reject the drop.
    create_clickhouse_iceberg_table(started_cluster, node2, namespace, table_name, "(x String)")
    node1.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")
    try:
        err = node1.query_and_get_error(
            f"DROP DATABASE IF EXISTS {CATALOG_NAME} ON CLUSTER cluster_simple",
            settings={"distributed_ddl_output_mode": "throw"},
        )
        assert "ON CLUSTER is not supported for DataLakeCatalog" in err, err
        assert node2.query(f"EXISTS DATABASE {CATALOG_NAME}") == "1\n"
        tables = {ident[-1] for ident in load_catalog_impl(started_cluster).list_tables(namespace)}
        assert table_name in tables, f"table must stay in the shared catalog: {tables}"
    finally:
        create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)


def test_on_cluster_ddl_rejected_through_alias_to_datalake_catalog(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_on_cluster_alias_{uuid.uuid4().hex}"
    table_name = f"{test_ref}_table"
    namespace = f"{test_ref}_namespace"
    alias_name = f"{test_ref}_alias"

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node1, namespace, table_name, "(x String)")
    for node in [node1, node2]:
        node.query(f"CREATE TABLE default.{alias_name} ENGINE = Alias('{CATALOG_NAME}', '{namespace}.{table_name}')")

    try:
        err = node1.query_and_get_error(
            f"ALTER TABLE default.{alias_name} ON CLUSTER cluster_simple ADD COLUMN y Int64",
            settings={"distributed_ddl_output_mode": "throw"},
        )
        assert "ON CLUSTER is not supported for DataLakeCatalog" in err, err
        columns = node1.query(f"DESCRIBE TABLE {CATALOG_NAME}.`{namespace}.{table_name}`")
        assert [line.split("\t")[0] for line in columns.splitlines()] == ["x"], columns
    finally:
        for node in [node1, node2]:
            node.query(f"DROP TABLE IF EXISTS default.{alias_name}")


def test_on_cluster_ddl_datalake_catalog_check_after_access_check(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_on_cluster_access_{uuid.uuid4().hex}"
    table_name = f"{test_ref}_table"
    namespace = f"{test_ref}_namespace"
    alias_name = f"{test_ref}_alias"
    user = f"user_{uuid.uuid4().hex}"

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node1, namespace, table_name, "(x String)")
    for node in [node1, node2]:
        node.query(f"CREATE TABLE default.{alias_name} ENGINE = Alias('{CATALOG_NAME}', '{namespace}.{table_name}')")
    node1.query(f"CREATE USER {user}")
    node1.query(f"GRANT CLUSTER ON *.* TO {user}")

    try:
        for query in [
            f"DROP DATABASE {CATALOG_NAME} ON CLUSTER cluster_simple",
            f"DROP TABLE {CATALOG_NAME}.`{namespace}.{table_name}` ON CLUSTER cluster_simple",
            f"ALTER TABLE {CATALOG_NAME}.`{namespace}.{table_name}` ON CLUSTER cluster_simple ADD COLUMN y Int64",
            f"OPTIMIZE TABLE {CATALOG_NAME}.`{namespace}.{table_name}` ON CLUSTER cluster_simple",
        ]:
            err = node1.query_and_get_error(query, user=user)
            assert "ACCESS_DENIED" in err, err

        alias_optimize = f"OPTIMIZE TABLE default.{alias_name} ON CLUSTER cluster_simple"
        err = node1.query_and_get_error(alias_optimize, user=user)
        assert "ACCESS_DENIED" in err, err

        node1.query(f"GRANT OPTIMIZE ON default.{alias_name} TO {user}")
        err = node1.query_and_get_error(alias_optimize, user=user)
        assert "ACCESS_DENIED" in err, err
    finally:
        node1.query(f"DROP USER IF EXISTS {user}")
        for node in [node1, node2]:
            node.query(f"DROP TABLE IF EXISTS default.{alias_name}")


def test_cluster_select_subquery_reads_once(started_cluster):
    # A subquery that the initiator reads with parallel replicas turned off still shares the files between replicas.
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_cluster_subquery_{uuid.uuid4().hex[:8]}"
    namespace = f"{test_ref}_namespace"
    table_name = f"{test_ref}_t"
    set_table_name = f"{test_ref}_u"
    table_ref = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    set_table_ref = f"{CATALOG_NAME}.`{namespace}.{set_table_name}`"

    for node in [node1, node2]:
        create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node1, namespace, table_name, "(id Int64)")
    create_clickhouse_iceberg_table(started_cluster, node1, namespace, set_table_name, "(id Int64)")

    insert_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    # One data file per INSERT.
    for i in range(4):
        node1.query(f"INSERT INTO {table_ref} VALUES ({2 * i + 1}), ({2 * i + 2})", settings=insert_settings)
    node1.query(f"INSERT INTO {set_table_ref} VALUES (1), (2), (3)", settings=insert_settings)

    parallel_replicas = {
        "enable_parallel_replicas": 1,
        "max_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
        "parallel_replicas_for_cluster_engines": 1,
    }
    assert node1.query(f"SELECT sum(id) FROM {table_ref}", settings=parallel_replicas) == "36\n"
    for query, expected in [
        (f"SELECT (SELECT sum(id) FROM {table_ref})", "36"),
        (f"SELECT (SELECT count() FROM {table_ref}) SETTINGS optimize_trivial_count_query = 0", "8"),
        (f"SELECT (SELECT uniqExact(id) FROM (SELECT id FROM {table_ref} ORDER BY id LIMIT 4))", "4"),
        (f"SELECT (SELECT sum(id) FROM {table_ref} WHERE id IN (SELECT id FROM {set_table_ref}))", "6"),
        (f"SELECT (SELECT sum(id) FROM {table_ref} WHERE id IN (SELECT id FROM {set_table_ref} ORDER BY id LIMIT 2))", "3"),
    ]:
        assert node1.query(query, settings=parallel_replicas).strip() == expected, query

    # Each replica gets the query once, and together they read every row once.
    query_id = uuid.uuid4().hex
    node1.query(f"SELECT (SELECT sum(id) FROM {table_ref})", settings=parallel_replicas, query_id=query_id)
    for node in [node1, node2]:
        node.query("SYSTEM FLUSH LOGS system.query_log")
    reads = [
        node.query(
            f"SELECT count(), sum(read_rows) FROM system.query_log WHERE initial_query_id = '{query_id}'"
            " AND NOT is_initial_query AND type = 'QueryFinish'"
        ).split()
        for node in [node1, node2]
    ]
    assert [int(r[0]) for r in reads] == [1, 1], reads
    assert sum(int(r[1]) for r in reads) == 8, reads

    drop_clickhouse_iceberg_table(node1, namespace, table_name)
    drop_clickhouse_iceberg_table(node1, namespace, set_table_name)


def test_cluster_insert(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_cluster_insert_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    load_catalog_impl(started_cluster)
    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node1, root_namespace, table_name, "(x String)"
    )

    parallel_replicas_settings = {
        "parallel_replicas_for_cluster_engines": 1,
        "enable_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
    }
    insert_settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        **parallel_replicas_settings,
    }

    node1.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('pablo');",
        settings=insert_settings,
    )
    node2.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('juan');",
        settings=insert_settings,
    )

    for replica in [node1, node2]:
        assert (
            replica.query(
                f"SELECT x FROM {CATALOG_NAME}.`{root_namespace}.{table_name}` ORDER BY x",
                settings=parallel_replicas_settings,
            )
            == "juan\npablo\n"
        )

    node1.query(
        f"DROP TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}`",
        settings=parallel_replicas_settings,
    )
    assert table_name not in node1.query(f"SHOW TABLES FROM {CATALOG_NAME}")


def test_cluster_select_in_subquery_over_another_table(started_cluster):
    # A replica reads the initiator's tasks only for the table of the query it receives, never for a table in its subqueries.
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_cluster_in_subquery_{uuid.uuid4().hex[:8]}"
    namespace = f"{test_ref}_namespace"
    for node in [node1, node2]:
        create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    for suffix in ["t", "u"]:
        create_clickhouse_iceberg_table(started_cluster, node1, namespace, f"{test_ref}_{suffix}", "(id Int64)")
    table_ref, set_table_ref = (f"{CATALOG_NAME}.`{namespace}.{test_ref}_{suffix}`" for suffix in ["t", "u"])

    insert_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    # A catalog table as the destination is a cluster storage on the initiator, which is never written by the replicas.
    dst_table_ref = f"default.{test_ref}_dst"
    for node, columns in [(node1, "(id Int64)"), (node2, "")]:
        node.query(
            f"CREATE TABLE {dst_table_ref} {columns} ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{test_ref}_dst/', "
            f"'{minio_access_key}', '{minio_secret_key}')",
            settings=insert_settings,
        )
    # One data file per INSERT.
    for i in range(4):
        node1.query(f"INSERT INTO {table_ref} VALUES ({2 * i + 1}), ({2 * i + 2})", settings=insert_settings)
    node1.query(f"INSERT INTO {set_table_ref} VALUES (1), (2), (3)", settings=insert_settings)

    parallel_replicas = {
        "enable_parallel_replicas": 1,
        "max_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
        "parallel_replicas_for_cluster_engines": 1,
    }

    def secondary_queries(query_id, column):
        for node in [node1, node2]:
            node.query("SYSTEM FLUSH LOGS system.query_log")
        return [
            node.query(
                f"SELECT count(), sum({column}) FROM system.query_log WHERE initial_query_id = '{query_id}'"
                " AND NOT is_initial_query AND type = 'QueryFinish'"
            ).split()
            for node in [node1, node2]
        ]

    # Every replica reads the table of the subquery whole.
    for query, expected in [
        (f"SELECT count() FROM {table_ref} WHERE id IN (SELECT id FROM {set_table_ref})", "3"),
        (f"SELECT count() FROM {table_ref} WHERE id IN (SELECT id FROM {set_table_ref} ORDER BY id LIMIT 2)", "2"),
        (f"SELECT sum(id) FROM {table_ref} WHERE id NOT IN (SELECT id FROM {set_table_ref})", "30"),
    ]:
        query_id = uuid.uuid4().hex
        assert node1.query(query, settings=parallel_replicas, query_id=query_id).strip() == expected, query
        reads = secondary_queries(query_id, "read_rows")
        assert [int(r[0]) for r in reads] == [1, 1], (query, reads)

    # A distributed INSERT SELECT from a catalog table still splits the files between the replicas.
    query_id = uuid.uuid4().hex
    node1.query(
        f"INSERT INTO {dst_table_ref} SELECT id FROM {table_ref}",
        settings={**parallel_replicas, **insert_settings, "parallel_distributed_insert_select": 1},
        query_id=query_id,
    )
    writes = secondary_queries(query_id, "written_rows")
    assert [int(r[0]) for r in writes] == [1, 1], writes
    assert sum(int(r[1]) for r in writes) == 8, writes
    assert node1.query(f"SELECT count(), sum(id) FROM {dst_table_ref}").strip() == "8\t36"

    # The replicas apply the filter that the initiator pushes down to the read of the table.
    query_id = uuid.uuid4().hex
    assert node1.query(
        f"SELECT count() FROM (SELECT id FROM {table_ref}) WHERE id > 6", settings=parallel_replicas, query_id=query_id
    ).strip() == "2"
    sent = secondary_queries(query_id, "result_rows")
    assert sum(int(r[1]) for r in sent) == 2, sent

    for node in [node1, node2]:
        node.query(f"DROP TABLE {dst_table_ref}")
    for suffix in ["t", "u"]:
        drop_clickhouse_iceberg_table(node1, namespace, f"{test_ref}_{suffix}")


def test_cluster_mutations(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_cluster_mutations_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node1, root_namespace, table_name, "(x String)"
    )

    parallel_replicas_settings = {
        "parallel_replicas_for_cluster_engines": 1,
        "enable_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
    }
    settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        **parallel_replicas_settings,
    }

    node1.query(
        f"INSERT INTO {table_ref} VALUES ('a'), ('b'), ('c'), ('d')", settings=settings
    )
    node1.query(f"ALTER TABLE {table_ref} DELETE WHERE x = 'a'", settings=settings)
    node1.query(f"DELETE FROM {table_ref} WHERE x = 'b'", settings=settings)
    node1.query(
        f"ALTER TABLE {table_ref} UPDATE x = 'z' WHERE x = 'c'", settings=settings
    )

    for replica in [node1, node2]:
        assert replica.query(f"SELECT x FROM {table_ref} ORDER BY x") == "d\nz\n"
        assert (
            replica.query(
                f"SELECT x FROM {table_ref} ORDER BY x",
                settings=parallel_replicas_settings,
            )
            == "d\nz\n"
        )


def test_cluster_truncate(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_cluster_truncate_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node1, root_namespace, table_name, "(x String)"
    )

    parallel_replicas_settings = {
        "parallel_replicas_for_cluster_engines": 1,
        "enable_parallel_replicas": 2,
        "cluster_for_parallel_replicas": "cluster_simple",
    }
    settings = {
        "allow_insert_into_iceberg": 1,
        **parallel_replicas_settings,
    }

    node1.query(f"INSERT INTO {table_ref} VALUES ('a'), ('b')", settings=settings)
    node1.query(f"TRUNCATE TABLE {table_ref}", settings=settings)

    for replica in [node1, node2]:
        for read_settings in [None, parallel_replicas_settings]:
            assert (
                replica.query(f"SELECT count() FROM {table_ref}", settings=read_settings)
                == "0\n"
            )

    node1.query(f"INSERT INTO {table_ref} VALUES ('c')", settings=settings)
    assert node2.query(f"SELECT x FROM {table_ref}") == "c\n"


def test_used_storages_in_query_log(started_cluster):
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]

    test_ref = f"test_query_log_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    load_catalog_impl(started_cluster)
    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node1, root_namespace, table_name, "(x String)"
    )
    node1.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('test_log');",
        settings={
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    query_id_non_cluster = uuid.uuid4().hex
    node1.query(
        f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`",
        query_id=query_id_non_cluster,
    )

    query_id_cluster = uuid.uuid4().hex
    node1.query(
        f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`"
        f" SETTINGS parallel_replicas_for_cluster_engines=1,"
        f" enable_parallel_replicas=2,"
        f" cluster_for_parallel_replicas='cluster_simple'",
        query_id=query_id_cluster,
    )

    node1.query("SYSTEM FLUSH LOGS")

    result_non_cluster = node1.query(
        f"SELECT used_storages FROM system.query_log"
        f" WHERE query_id = '{query_id_non_cluster}' AND type = 'QueryFinish'"
    ).strip()
    assert (
        "'IcebergS3'" in result_non_cluster
    ), f"Non-cluster: expected IcebergS3 in used_storages, got {result_non_cluster}"

    result_cluster = node1.query(
        f"SELECT used_storages FROM system.query_log"
        f" WHERE query_id = '{query_id_cluster}' AND type = 'QueryFinish'"
    ).strip()
    assert (
        "'IcebergS3'" in result_cluster
    ), f"Cluster: expected IcebergS3 in used_storages, got {result_cluster}"


def test_not_specified_catalog_type(started_cluster):
    node = started_cluster.instances["node1"]
    settings = {
        "warehouse": "demo",
        "storage_endpoint": "http://minio1:9001/warehouse-rest",
    }

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")

    with pytest.raises(QueryRuntimeException) as exc_info:
        node.query(
            f"""CREATE DATABASE {CATALOG_NAME} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
SETTINGS {",".join((k + "=" + repr(v) for k, v in settings.items()))}""",
            settings={
                "allow_database_iceberg": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
        )
    message = str(exc_info.value)
    assert "Unspecified catalog type" in message, message
    assert "Code: 36" in message, message


def test_system_tables_with_nullptr_table(started_cluster):
    """
    Test that querying system.tables does not crash when DataLake database
    returns nullptr for some tables (e.g. when table metadata fetch fails).
    Reproduces: https://github.com/ClickHouse/clickhouse-core-incidents/issues/1434
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace = f"{root_namespace}_test_nullptr"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    table_name = "test_table"
    create_table(catalog, namespace, table_name)

    num_rows = 5
    arrow_data = pa.table(
        {
            "datetime": [datetime.now() for _ in range(num_rows)],
            "symbol": [f"sym_{i}" for i in range(num_rows)],
            "bid": [float(i) for i in range(num_rows)],
            "ask": [float(i + 1) for i in range(num_rows)],
            "details": [{"created_by": f"user_{i}"} for i in range(num_rows)],
        },
        schema=pa.schema(
            [
                pa.field("datetime", pa.timestamp("us")),
                pa.field("symbol", pa.string()),
                pa.field("bid", pa.float64()),
                pa.field("ask", pa.float64()),
                pa.field(
                    "details", pa.struct([pa.field("created_by", pa.string())])
                ),
            ]
        ),
    )
    iceberg_table = catalog.load_table(f"{namespace}.{table_name}")
    iceberg_table.append(arrow_data)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    ## Enable the failpoint so that tryGetTableImpl returns nullptr for all tables.
    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_return_nullptr")

    try:
        ## getFilteredTables with engine_column populated (a former crash site). The table
        ## whose storage object could not be resolved is now KEPT in the listing with an empty
        ## engine, rather than being silently dropped.
        result = node.query(
            f"SELECT name, engine FROM system.tables WHERE database = '{CATALOG_NAME}' "
            f"SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert table_name in result
        ## engine is empty for the unresolved table (nothing after the name + tab).
        assert f"{table_name}\t" in result or f"{table_name}." in result

        ## fillData main loop path: the row is present (not dropped) even though every
        ## storage-dependent column is defaulted.
        result = node.query(
            f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' "
            f"SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert int(result.strip()) >= 1

        ## A predicate on engine still filters correctly: the unresolved table has an empty
        ## engine, so it does not match a concrete engine pattern.
        result = node.query(
            f"SELECT count(engine) FROM system.tables WHERE database = '{CATALOG_NAME}' "
            f"AND engine LIKE '%ReplicatedMergeTree' "
            f"SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert result.strip() == "0"
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT datalake_try_get_table_return_nullptr"
        )

    ## After disabling the failpoint, verify normal operation still works.
    result = node.query(
        f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' "
        f"AND name ILIKE '%{table_name}%' "
        f"SETTINGS show_data_lake_catalogs_in_system_tables = 1"
    )
    assert int(result.strip()) > 0

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


def test_create_table_as(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"ctas_{uuid.uuid4().hex}"
    source = f"default.src_{namespace}"
    catalog = load_catalog_impl(started_cluster)
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    node.query(
        f"CREATE TABLE {source} (id Int64, name String, dt Date) "
        "ENGINE = MergeTree PARTITION BY toYearNumSinceEpoch(dt) ORDER BY (id, name)"
    )
    node.query(
        f"CREATE MATERIALIZED VIEW {source}_mv ENGINE = MergeTree "
        f"PARTITION BY toYearNumSinceEpoch(dt) ORDER BY (id, name) AS SELECT * FROM {source}"
    )

    for name, source_table, explicit_engine, keys in [
        ("inherited", source, False, ""),
        ("explicit_engine", source, True, ""),
        ("from_mv", f"{source}_mv", True, ""),
        ("override", source, False, "PARTITION BY id ORDER BY name"),
    ]:
        target = f"{CATALOG_NAME}.`{namespace}.{name}`"
        engine = (
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/{name}/', "
            f"'{minio_access_key}', '{minio_secret_key}')"
            if explicit_engine
            else ""
        )
        node.query(
            f"CREATE TABLE {target} AS {source_table} {engine} {keys}",
            settings={
                **settings,
                "datalake_ignore_unsupported_table_properties": int(
                    not explicit_engine
                ),
            },
        )
        table = catalog.load_table(f"{namespace}.{name}")
        assert [field.name for field in table.schema().fields] == ["id", "name", "dt"]
        assert [
            (field.source_id, str(field.transform)) for field in table.spec().fields
        ] == ([(1, "identity")] if keys else [(3, "year")])
        assert [
            (field.source_id, str(field.transform))
            for field in table.sort_order().fields
        ] == ([(2, "identity")] if keys else [(1, "identity"), (2, "identity")])
        node.query(f"DROP TABLE {target}")

    node.query(f"DROP TABLE {source}_mv")
    node.query(f"DROP TABLE {source}")


def test_create_table_as_mv_external_target_requires_grant(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"ctas_mv_grant_{uuid.uuid4().hex}"
    source = f"default.src_{namespace}"
    user = f"user_{uuid.uuid4().hex}"
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"CREATE TABLE {source}_target (visible Int64, private_sort_key Int64) "
        "ENGINE = MergeTree ORDER BY private_sort_key"
    )
    node.query(
        f"CREATE MATERIALIZED VIEW {source}_mv TO {source}_target (visible Int64) "
        f"AS SELECT visible FROM {source}_target"
    )
    node.query(f"CREATE USER {user}")
    try:
        node.query(f"GRANT SHOW COLUMNS ON {source}_mv TO {user}")
        node.query(f"GRANT CREATE TABLE ON {CATALOG_NAME}.* TO {user}")
        node.query(f"GRANT READ, WRITE ON S3 TO {user}")

        target = f"{CATALOG_NAME}.`{namespace}.copy`"
        create_query = (
            f"CREATE TABLE {target} AS {source}_mv "
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/copy/', "
            f"'{minio_access_key}', '{minio_secret_key}')"
        )
        error = node.query_and_get_error(create_query, user=user, settings=settings)
        assert "ACCESS_DENIED" in error, error
        assert "private_sort_key" not in error, error
        assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '{namespace}.%'") == ""

        # With the privilege on the target its sorting key is inherited, and it names a column the view does not expose.
        node.query(f"GRANT SHOW COLUMNS ON {source}_target TO {user}")
        error = node.query_and_get_error(create_query, user=user, settings=settings)
        assert "ACCESS_DENIED" not in error, error
        assert "private_sort_key" in error, error

        # An `Alias` as the external target forwards to the protected table, which needs its own privilege.
        node.query(f"REVOKE SHOW COLUMNS ON {source}_target FROM {user}")
        node.query(f"CREATE TABLE {source}_alias ENGINE = Alias('default', 'src_{namespace}_target')")
        node.query(
            f"CREATE MATERIALIZED VIEW {source}_alias_mv TO {source}_alias (visible Int64) "
            f"AS SELECT visible FROM {source}_target"
        )
        node.query(f"GRANT SHOW COLUMNS ON {source}_alias_mv TO {user}")
        node.query(f"GRANT SHOW COLUMNS ON {source}_alias TO {user}")
        error = node.query_and_get_error(
            create_query.replace(f"AS {source}_mv ", f"AS {source}_alias_mv "), user=user, settings=settings
        )
        assert "ACCESS_DENIED" in error, error
        assert "private_sort_key" not in error, error
        assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '{namespace}.%'") == ""
    finally:
        node.query(f"DROP USER IF EXISTS {user}")
        node.query(f"DROP TABLE IF EXISTS {source}_alias_mv")
        node.query(f"DROP TABLE IF EXISTS {source}_alias")
        node.query(f"DROP TABLE IF EXISTS {source}_mv")
        node.query(f"DROP TABLE IF EXISTS {source}_target")


def test_create_table_json_ast_with_columns_and_as_requires_source_grant(started_cluster):
    # Unlike SQL, the `clickhouse_json` dialect can combine explicit columns with `AS source`.
    node = started_cluster.instances["node1"]
    namespace = f"ctas_json_grant_{uuid.uuid4().hex}"
    source = f"src_{namespace}"
    user = f"user_{uuid.uuid4().hex}"
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    json_settings = {**settings, "enable_json_ast_dialect": 1, "dialect": "clickhouse_json"}
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"CREATE TABLE default.{source} (x Int64, d Date) "
        "ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY"
    )
    node.query(f"CREATE USER {user}")
    try:
        node.query(f"GRANT CREATE TABLE ON {CATALOG_NAME}.* TO {user}")
        node.query(f"GRANT READ, WRITE ON S3 TO {user}")

        create_ast = json.loads(node.query(
            f"SELECT parseQueryToJSON('CREATE TABLE {CATALOG_NAME}.`{namespace}.copy` (x Int64) ENGINE = Iceberg')"
        ))
        create_ast["as_database"] = "default"
        create_ast["as_table"] = source
        create_query = json.dumps(create_ast)

        error = node.query_and_get_error(create_query, user=user, settings=json_settings)
        assert "ACCESS_DENIED" in error, error
        assert "TTL" not in error, error
        assert node.query(f"SHOW TABLES FROM {CATALOG_NAME} LIKE '{namespace}.%'") == ""

        # With the privilege the source definition is inspected and its TTL is rejected.
        node.query(f"GRANT SHOW COLUMNS ON default.{source} TO {user}")
        error = node.query_and_get_error(create_query, user=user, settings=json_settings)
        assert "ACCESS_DENIED" not in error, error
        assert "has TTL" in error, error
    finally:
        node.query(f"DROP USER IF EXISTS {user}")
        node.query(f"DROP TABLE IF EXISTS default.{source}")


@pytest.mark.parametrize("column_definition,explicit_engine", [
    ("name String CODEC(ZSTD)", False),
    ("dt Date TTL dt + INTERVAL 1 DAY", True),
])
def test_create_table_as_rejects_column_modifiers(started_cluster, column_definition, explicit_engine):
    node = started_cluster.instances["node1"]
    namespace = f"ctas_colmod_{uuid.uuid4().hex}"
    src_table = "src_colmod"
    target = f"{CATALOG_NAME}.`{namespace}.copied`"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    engine = (
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/copied/', "
        f"'{minio_access_key}', '{minio_secret_key}')" if explicit_engine else ""
    )
    ddl = f"CREATE TABLE {target} AS default.{src_table} {engine}"
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    node.query(f"DROP TABLE IF EXISTS default.{src_table}")
    node.query(
        f"CREATE TABLE default.{src_table} (id Int64, {column_definition}) "
        "ENGINE = MergeTree ORDER BY id"
    )
    error = node.query_and_get_error(
        ddl, settings=settings,
    )
    assert (
        "COMMENT, CODEC, TTL, STATISTICS, SETTINGS, and PRIMARY KEY are not supported"
        in error
    )

    node.query(
        ddl,
        settings={
            **settings,
            "datalake_ignore_unsupported_table_properties": 1,
        },
    )
    table = load_catalog_impl(started_cluster).load_table(f"{namespace}.copied")
    assert [field.name for field in table.schema().fields] == ["id", column_definition.split()[0]]
    node.query(f"DROP TABLE {target}")
    node.query(f"DROP TABLE default.{src_table}")


@pytest.mark.parametrize("source_property,explicit_engine", [("primary_key", False), ("index", True)])
def test_create_table_as_rejects_source_storage_clauses(
    started_cluster, source_property, explicit_engine
):
    node = started_cluster.instances["node1"]
    namespace = f"ctas_storage_{uuid.uuid4().hex}"
    src_table = "src_storage"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    node.query(f"DROP TABLE IF EXISTS default.{src_table}")
    index = (
        ", INDEX idx name TYPE bloom_filter GRANULARITY 1"
        if source_property == "index"
        else ""
    )
    primary_key = "PRIMARY KEY id" if source_property == "primary_key" else ""
    node.query(
        f"CREATE TABLE default.{src_table} (id Int64, name String{index}) "
        f"ENGINE = MergeTree {primary_key} ORDER BY (id, name)"
    )
    engine = (
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/copied/', "
        f"'{minio_access_key}', '{minio_secret_key}')"
        if explicit_engine
        else ""
    )
    target = f"{CATALOG_NAME}.`{namespace}.copied`"
    ddl = f"CREATE TABLE {target} AS default.{src_table} {engine}"
    settings = {
        "allow_database_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
    }
    error = node.query_and_get_error(ddl, settings=settings)
    expected_error = (
        "has PRIMARY KEY, which a DataLakeCatalog table cannot represent"
        if source_property == "primary_key"
        else "does not support PRIMARY KEY, indices"
    )
    assert expected_error in error

    node.query(
        ddl,
        settings={
            **settings,
            "datalake_ignore_unsupported_table_properties": 1,
        },
    )
    table = load_catalog_impl(started_cluster).load_table(f"{namespace}.copied")
    assert [field.name for field in table.schema().fields] == ["id", "name"]
    node.query(f"DROP TABLE {target}")
    node.query(f"DROP TABLE default.{src_table}")


def test_create_table_explicit_columns(started_cluster):
    node = started_cluster.instances["node1"]

    namespace = f"test_ctex_{uuid.uuid4().hex}.a.b"
    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )

    node.query(
        f"""
        CREATE TABLE {CATALOG_NAME}.`{namespace}.explicit`
        (
            id Int64,
            name String,
            value Float64
        )
        PARTITION BY id
        ORDER BY name
        SETTINGS allow_database_iceberg=1;
    """
    )

    tbl = catalog.load_table(f"{namespace}.explicit")
    assert tbl.location().rstrip("/") == f"s3://warehouse-rest/data/{namespace}/explicit"
    col_names = [f.name for f in tbl.schema().fields]
    assert col_names == ["id", "name", "value"]

    iceberg_types = {f.name: str(f.field_type) for f in tbl.schema().fields}
    assert iceberg_types["id"] == "long"
    assert iceberg_types["name"] == "string"
    assert iceberg_types["value"] == "double"

    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{namespace}.explicit` VALUES (1, 'a', 1.5);",
        settings={
            "allow_insert_into_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    assert (
        node.query(
            f"SELECT id, name, value FROM {CATALOG_NAME}.`{namespace}.explicit`"
        )
        == "1\ta\t1.5\n"
    )

    node.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace}.explicit` SETTINGS allow_database_iceberg=1"
    )


def test_create_non_table_rejected(started_cluster):
    node = started_cluster.instances["node1"]

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    for ddl in [
        f"CREATE VIEW {CATALOG_NAME}.`ns.v` AS SELECT 1",
        f"CREATE MATERIALIZED VIEW {CATALOG_NAME}.`ns.mv` ENGINE = Memory AS SELECT 1",
        f"ATTACH TABLE {CATALOG_NAME}.`ns.attached` (x Int32) ENGINE = Memory",
        f"CREATE OR REPLACE TABLE {CATALOG_NAME}.`ns.replaced` (x Int32)",
        f"CREATE TABLE {CATALOG_NAME}.`ns.from_table_function` AS numbers(10)",
    ]:
        err = node.query_and_get_error(ddl, settings={"allow_database_iceberg": 1})
        assert "supports only plain CREATE TABLE" in err

    node.query("DROP TABLE IF EXISTS default.src_clone")
    node.query(
        "CREATE TABLE default.src_clone (x Int32) ENGINE = MergeTree ORDER BY x"
    )
    err = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`ns.cloned` CLONE AS default.src_clone",
        settings={"allow_database_iceberg": 1},
    )
    assert "supports only plain CREATE TABLE" in err
    node.query("DROP TABLE default.src_clone")

    err = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`ns.mem` (x Int32) ENGINE = Memory",
        settings={"allow_database_iceberg": 1},
    )
    assert "stores Iceberg-family tables" in err


def test_create_table_unsupported_clauses(started_cluster):
    node = started_cluster.instances["node1"]

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    base_ddl = f"CREATE TABLE {CATALOG_NAME}.`ns.unsupp` (id Int64, name String)"
    for clause in [
        "PRIMARY KEY id ORDER BY id",
        "ORDER BY id SAMPLE BY id",
        "ORDER BY id TTL toDate('2099-01-01')",
        "ORDER BY id SETTINGS index_granularity = 8192",
        "ORDER BY id UNIQUE KEY id",
    ]:
        err = node.query_and_get_error(
            f"{base_ddl} {clause}",
            settings={"allow_database_iceberg": 1, "allow_experimental_unique_key": 1},
        )
        assert "supports only PARTITION BY and ORDER BY" in err

    err = node.query_and_get_error(
        f"{base_ddl} ORDER BY id COMMENT 'tbl comment'",
        settings={"allow_database_iceberg": 1},
    )
    assert "Table COMMENT is not supported" in err

    for table_element in [
        "INDEX idx_name name TYPE bloom_filter GRANULARITY 1",
        "PROJECTION p (SELECT id ORDER BY name)",
        "CONSTRAINT c CHECK id > 0",
    ]:
        err = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`ns.unsupp_elem` (id Int64, name String, {table_element}) ORDER BY id",
            settings={"allow_database_iceberg": 1},
        )
        assert "does not support PRIMARY KEY, indices" in err

    # Column-level PRIMARY KEY is normalized into the storage-level clause, covered above.
    for col_clause in [
        "(id Int64 COMMENT 'pk', name String)",
        "(id Int64, name String CODEC(ZSTD))",
        "(id Int64, dt Date TTL dt + INTERVAL 1 DAY)",
        "(id Int64, name String SETTINGS (max_compress_block_size = 1))",
    ]:
        err = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`ns.unsupp_col` {col_clause} ORDER BY id",
            settings={"allow_database_iceberg": 1},
        )
        assert "COMMENT, CODEC, TTL, STATISTICS, SETTINGS, and PRIMARY KEY are not supported" in err

    err = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`ns.unsupp_col` (id Int64, p Tuple(a Int64), CODEC p.a (ZSTD(3))) ORDER BY id",
        settings={"allow_database_iceberg": 1, "enable_subcolumn_codecs": 1},
    )
    assert "COMMENT, CODEC, TTL, STATISTICS, SETTINGS, and PRIMARY KEY are not supported" in err

    for col_clause in [
        "(id Int64, d Int64 DEFAULT 1)",
        "(id Int64, d Int64 MATERIALIZED id + 1)",
    ]:
        err = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`ns.unsupp_def` {col_clause} ORDER BY id",
            settings={"allow_database_iceberg": 1},
        )
        assert "is not yet supported" in err


def test_create_table_with_engine_unsupported_clauses(started_cluster):
    node = started_cluster.instances["node1"]

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    err = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`ns.engine_unsupp` (id Int64) "
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/engine_unsupp/', "
        f"'{minio_access_key}', '{minio_secret_key}') PRIMARY KEY id",
        settings={"allow_database_iceberg": 1},
    )
    assert "PRIMARY KEY, SAMPLE BY, TTL, and UNIQUE KEY are not supported" in err


@pytest.mark.parametrize("explicit_engine", [False, True])
def test_create_table_ignore_unsupported_properties(started_cluster, explicit_engine):
    node = started_cluster.instances["node1"]
    namespace = f"ignore_properties_{uuid.uuid4().hex}"
    target = f"{CATALOG_NAME}.`{namespace}.created`"
    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    engine = (
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/created/', "
        f"'{minio_access_key}', '{minio_secret_key}')" if explicit_engine else ""
    )
    ddl = (
        f"CREATE TABLE {target} (id Int64, name String CODEC(ZSTD), dt Date, "
        "INDEX idx name TYPE bloom_filter GRANULARITY 1, CONSTRAINT positive CHECK id > 0) "
        f"{engine} PARTITION BY id ORDER BY name PRIMARY KEY name TTL dt + INTERVAL 1 DAY "
        "COMMENT 'ignored comment'"
    )
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
    assert "PRIMARY KEY" in node.query_and_get_error(ddl, settings=settings)
    settings["datalake_ignore_unsupported_table_properties"] = 1
    node.query(ddl, settings=settings)
    table = load_catalog_impl(started_cluster).load_table(f"{namespace}.created")
    assert [field.name for field in table.schema().fields] == ["id", "name", "dt"]
    assert [(field.source_id, str(field.transform)) for field in table.spec().fields] == [(1, "identity")]
    assert [(field.source_id, str(field.transform)) for field in table.sort_order().fields] == [(2, "identity")]
    node.query(f"DROP TABLE {target}")


def test_create_table_unsupported_key_expressions(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"ignore_keys_{uuid.uuid4().hex}"
    create_clickhouse_iceberg_database(
        started_cluster, node, CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    for suffix, keys, partition_count, sort_count in [
        ("partition", "PARTITION BY (id, id + 1) ORDER BY id", 0, 1),
        ("sort", "PARTITION BY id ORDER BY (id, id + 1)", 1, 0),
        ("duplicate_source", "PARTITION BY (icebergBucket(8, id), icebergTruncate(16, id)) ORDER BY id", 0, 1),
        ("nested_empty_tuple", "PARTITION BY (id, tuple()) ORDER BY id", 0, 1),
    ]:
        target = f"{CATALOG_NAME}.`{namespace}.{suffix}`"
        ddl = f"CREATE TABLE {target} (id Int64) {keys}"
        settings = {"allow_database_iceberg": 1}
        assert "Cannot represent" in node.query_and_get_error(ddl, settings=settings)
        settings["datalake_ignore_unsupported_table_properties"] = 1
        node.query(ddl, settings=settings)
        table = load_catalog_impl(started_cluster).load_table(f"{namespace}.{suffix}")
        assert len(table.spec().fields) == partition_count
        assert len(table.sort_order().fields) == sort_count
        node.query(f"DROP TABLE {target}")

    for key in [
        "PARTITION BY missing + 1",
        "ORDER BY nonexistent_function(id)",
        "PRIMARY KEY missing",
        "TTL missing + INTERVAL 1 DAY",
    ]:
        error = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`{namespace}.invalid` (id Int64) {key}",
            settings={"allow_database_iceberg": 1, "datalake_ignore_unsupported_table_properties": 1},
        )
        assert "UNKNOWN_IDENTIFIER" in error or "UNKNOWN_FUNCTION" in error


def test_create_table_invalid_partition_transforms(started_cluster):
    node = started_cluster.instances["node1"]

    namespace = f"test_invalid_part_{uuid.uuid4().hex}"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )

    for i, transform in enumerate(
        ["icebergBucket(0, id)", "icebergTruncate(0, id)"]
    ):
        tbl = f"bad_{i}"
        err = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`{namespace}.{tbl}` (id Int64) "
            f"PARTITION BY {transform}",
            settings={"allow_database_iceberg": 1, "datalake_ignore_unsupported_table_properties": 1},
        )
        assert "positive" in err, err
        assert tbl not in [t[1] for t in catalog.list_tables(namespace)]



def test_create_table_with_engine_namespace_location(started_cluster):
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_engine_location_{uuid.uuid4().hex[:8]}"
    table_dir = f"engine_ns_location_{uuid.uuid4().hex[:8]}"
    catalog = load_catalog_impl(started_cluster)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    node.query(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.first` (id Int64) "
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_dir}/', "
        f"'{minio_access_key}', '{minio_secret_key}')",
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    table_location = catalog.load_table(f"{namespace}.first").location().rstrip("/")
    assert table_location.endswith(table_dir), table_location

    # The catalog assigns the location of the namespace it creates for this table. The table's own directory
    # must not become the namespace default location, or later tables in this namespace would land inside it.
    ns_location = catalog.load_namespace_properties(namespace).get("location")
    if ns_location is not None:
        ns_location = ns_location.rstrip("/")
        assert ns_location != table_location, (ns_location, table_location)
        assert not ns_location.startswith(table_location + "/"), (ns_location, table_location)

    node.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace}.first`",
        settings={"allow_database_iceberg": 1},
    )


def test_create_table_with_engine_arguments_not_representable(started_cluster):
    # Per-table endpoints and credentials cannot survive reopening through the catalog.
    node = started_cluster.instances["node1"]
    namespace = f"engine_args_{uuid.uuid4().hex}"
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    for arguments, expected in [
        (
            "'http://minio1:9001/warehouse-rest/engine_args/', 'other_key', 'other_secret'",
            "per-table storage credentials cannot be preserved",
        ),
        (
            f"'http://other-minio:9000/other-bucket/engine_args/', '{minio_access_key}', '{minio_secret_key}'",
            "is outside the `storage_endpoint`",
        ),
        (
            f"'http://minio1:9001/warehouse-rest/engine_args/', '{minio_access_key}', '{minio_secret_key}', 'Parquet'",
            "per-table storage credentials cannot be preserved",
        ),
    ]:
        error = node.query_and_get_error(
            f"CREATE TABLE {CATALOG_NAME}.`{namespace}.rejected` (id Int64) ENGINE = IcebergS3({arguments})",
            settings={
                "allow_database_iceberg": 1,
                "datalake_ignore_unsupported_table_properties": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
        )
        assert expected in error

    catalog = load_catalog_impl(started_cluster)
    assert namespace not in {".".join(ns) for ns in catalog.list_namespaces()}


def test_show_create_table_round_trip_partition_and_sort_order(started_cluster):
    node = started_cluster.instances["node1"]

    suffix = uuid.uuid4().hex[:8]
    namespace = f"test_show_create_keys_{suffix}"
    source_table_name = f"source_{suffix}"
    target_table_name = f"target_{suffix}"
    settings = {
        "allow_database_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
    }

    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )

    source_table = f"{CATALOG_NAME}.`{namespace}.{source_table_name}`"
    target_table = f"{CATALOG_NAME}.`{namespace}.{target_table_name}`"
    node.query(
        f"""
        CREATE TABLE {source_table} (id Int64, dt Date, name String)
        PARTITION BY (toYearNumSinceEpoch(dt), icebergBucket(8, id))
        ORDER BY (id, name DESC)
        """,
        settings=settings,
    )

    create_query = node.query(
        f"SHOW CREATE TABLE {source_table} FORMAT TSVRaw",
        settings={"format_display_secrets_in_show_and_select": 1},
    )
    assert "ENGINE = Iceberg(" in create_query
    assert "PARTITION BY (icebergYear(dt), icebergBucket(8, id))" in create_query
    assert "ORDER BY tuple(id, name DESC)" in create_query

    create_query = create_query.replace(
        f"`{namespace}.{source_table_name}`", f"`{namespace}.{target_table_name}`"
    ).replace(f"/{source_table_name}/", f"/{target_table_name}/")
    node.query(create_query, settings=settings)

    catalog = load_catalog_impl(started_cluster)
    source = catalog.load_table(f"{namespace}.{source_table_name}")
    target = catalog.load_table(f"{namespace}.{target_table_name}")

    def partition_fields(tbl):
        return [(f.source_id, str(f.transform)) for f in tbl.spec().fields]

    def sort_fields(tbl):
        return [
            (f.source_id, str(f.transform), str(f.direction))
            for f in tbl.sort_order().fields
        ]

    assert partition_fields(target) == partition_fields(source)
    assert sort_fields(target) == sort_fields(source)

    node.query(f"DROP TABLE {source_table}", settings=settings)
    node.query(f"DROP TABLE {target_table}", settings=settings)


@pytest.mark.parametrize("unsupported_key", ["partition", "sort", "duplicate_partition_source"])
def test_unsupported_catalog_keys(started_cluster, unsupported_key):
    node = started_cluster.instances["node1"]

    suffix = uuid.uuid4().hex[:8]
    namespace = f"test_show_create_unrepresentable_keys_{suffix}"
    table_name = f"table_{suffix}"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    schema = Schema(
        NestedField(field_id=1, name="symbol", field_type=StringType(), required=False),
        NestedField(
            field_id=2,
            name="details",
            field_type=StructType(
                NestedField(
                    field_id=3,
                    name="created_by",
                    field_type=StringType(),
                    required=False,
                ),
            ),
            required=False,
        ),
    )
    create_table(
        catalog,
        namespace,
        table_name,
        schema=schema,
        partition_spec=(
            PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=BucketTransform(8), name="symbol_bucket"),
                PartitionField(source_id=1, field_id=1001, transform=TruncateTransform(16), name="symbol_trunc"),
            )
            if unsupported_key == "duplicate_partition_source"
            else PartitionSpec(
                PartitionField(
                    source_id=3 if unsupported_key == "partition" else 1,
                    field_id=1000,
                    transform=IdentityTransform(),
                    name="created_by" if unsupported_key == "partition" else "symbol",
                )
            )
        ),
        # A sort field on a nested column cannot be represented; `null-order` does not affect representability.
        sort_order=SortOrder(
            SortField(
                source_id=3 if unsupported_key == "sort" else 1,
                transform=IdentityTransform(),
            )
        ),
    )

    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )
    source = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    unsupported_clause = (
        "PARTITION BY" if unsupported_key != "sort" else "ORDER BY"
    )
    supported_clause = "ORDER BY" if unsupported_key != "sort" else "PARTITION BY"
    settings = {"allow_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    # Reading existing tables does not require a representable `CREATE TABLE` definition.
    assert node.query(f"SELECT * FROM {source}") == ""
    error = node.query_and_get_error(f"SHOW CREATE TABLE {source}", settings=settings)
    assert f"Cannot represent {unsupported_clause}" in error
    create_query = node.query(
        f"SHOW CREATE TABLE {source} FORMAT TSVRaw",
        settings={**settings, "datalake_ignore_unsupported_table_properties": 1},
    )
    assert unsupported_clause not in create_query
    assert supported_clause in create_query

    engine = (
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/copied/', "
        f"'{minio_access_key}', '{minio_secret_key}')"
        if unsupported_key == "sort"
        else ""
    )
    target = f"{CATALOG_NAME}.`{namespace}.copied`"
    ddl = f"CREATE TABLE {target} AS {source} {engine}"
    error = node.query_and_get_error(ddl, settings=settings)
    assert f"Cannot represent {unsupported_clause}" in error
    node.query(
        ddl, settings={**settings, "datalake_ignore_unsupported_table_properties": 1}
    )
    copied = catalog.load_table(f"{namespace}.copied")
    assert [field.name for field in copied.schema().fields] == ["symbol", "details"]
    assert len(copied.spec().fields) == (0 if unsupported_key != "sort" else 1)
    assert len(copied.sort_order().fields) == (0 if unsupported_key == "sort" else 1)
    node.query(f"DROP TABLE {target}")
    node.query(f"DROP TABLE {source}")


def test_create_table_with_engine_virtual_hosted_location_rejected(started_cluster):
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_engine_vhost_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        {
            "storage_endpoint": "https://s3.company.test/root",
            "storage_uri_style": "virtual_hosted",
        },
    )

    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.other_endpoint` (id Int64) "
        f"ENGINE = IcebergS3('http://other-minio:9000/other-bucket/p/', "
        f"'{minio_access_key}', '{minio_secret_key}')",
        settings={
            "allow_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    assert "explicit table `ENGINE` is not supported with `storage_uri_style = 'virtual_hosted'`" in error, error

    catalog = load_catalog_impl(started_cluster)
    assert namespace not in {".".join(ns) for ns in catalog.list_namespaces()}


def test_create_table_azure_base_location_outside_storage_endpoint_rejected(started_cluster):
    # The table would be reopened in the container of `storage_endpoint` with the other container as a path prefix.
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_azure_container_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        {
            "storage_endpoint": "abfss://container-a@account.dfs.core.windows.net",
            "default_base_location": "abfss://container-b@account.dfs.core.windows.net/base",
        },
    )

    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.t` (id Int64) ENGINE = IcebergAzure",
        settings={"allow_database_iceberg": 1},
    )
    assert "is reopened under `storage_endpoint`" in error, error
    assert "abfss://container-a@account.dfs.core.windows.net/container-b/base/" in error, error

    catalog = load_catalog_impl(started_cluster)
    assert namespace not in {".".join(ns) for ns in catalog.list_namespaces()}


@pytest.mark.parametrize("database_settings,reopened_prefix", [
    ({"force_add_bucket": 1}, "s3://warehouse-rest/warehouse-rest/data/"),
    (
        {"storage_endpoint": "https://s3.company.test/root", "storage_uri_style": "virtual_hosted"},
        "s3://warehouse-rest/root/data/",
    ),
])
def test_create_table_base_location_reopened_elsewhere_rejected(started_cluster, database_settings, reopened_prefix):
    # The catalog writes the metadata under the default base location, which the table is not reopened at.
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_reopened_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        {"default_base_location": "s3://warehouse-rest/data", **database_settings},
    )

    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.t` (id Int64)",
        settings={"allow_database_iceberg": 1},
    )
    assert "is reopened under `storage_endpoint`" in error, error
    assert f"{reopened_prefix}{namespace}/t" in error, error

    catalog = load_catalog_impl(started_cluster)
    assert namespace not in {".".join(ns) for ns in catalog.list_namespaces()}


def test_create_table_percent_encoded_base_location_rejected(started_cluster):
    # The catalog writes the metadata under the key as written, while the table is reopened at the percent-decoded key.
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_percent_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        {"storage_endpoint": "", "default_base_location": "s3://warehouse-rest/data%20folder"},
    )

    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.t` (id Int64)",
        settings={"allow_database_iceberg": 1},
    )
    assert "BAD_ARGUMENTS" in error, error
    assert f"s3://warehouse-rest/data%20folder/{namespace}/t" in error, error

    catalog = load_catalog_impl(started_cluster)
    assert namespace not in {".".join(ns) for ns in catalog.list_namespaces()}


def test_create_table_namespace_location_force_add_bucket_rejected(started_cluster):
    # `force_add_bucket` puts the bucket in front of the location again on every reopening,
    # so no location under the namespace names the objects the table is reopened at.
    node = started_cluster.instances["node1"]

    namespace = f"test_ns_location_force_add_bucket_{uuid.uuid4().hex[:8]}"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace, properties={"location": f"s3://warehouse-rest/{namespace}"})

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME, {"force_add_bucket": 1})

    error = node.query_and_get_error(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.t` (id Int64)",
        settings={"allow_database_iceberg": 1},
    )
    assert "is reopened under `storage_endpoint`" in error, error
    assert f"s3://warehouse-rest/warehouse-rest/warehouse-rest/{namespace}/t" in error, error

    assert catalog.list_tables(namespace) == []


def test_drop_table_purge_with_query_setting(started_cluster):
    node = started_cluster.instances["node1"]

    namespace = "test_drop_purge_ns"
    catalog = load_catalog_impl(started_cluster)
    minio_client = started_cluster.minio_client

    create_clickhouse_iceberg_database(
        started_cluster,
        node,
        CATALOG_NAME,
        additional_settings={"default_base_location": "s3://warehouse-rest/data"},
    )

    for table in ["to_keep", "to_purge"]:
        node.query(
            f"DROP TABLE IF EXISTS {CATALOG_NAME}.`{namespace}.{table}` SETTINGS allow_database_iceberg=1"
        )
        node.query(
            f"""
            CREATE TABLE {CATALOG_NAME}.`{namespace}.{table}`
            (
                id Int64
            )
            SETTINGS allow_database_iceberg=1;
        """
        )

    node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`{namespace}.missing`")

    def table_prefix(table):
        location = catalog.load_table(f"{namespace}.{table}").location()
        assert location.startswith("s3://warehouse-rest/")
        prefix = location[len("s3://warehouse-rest/"):].rstrip("/") + "/"
        assert list(
            minio_client.list_objects("warehouse-rest", prefix=prefix, recursive=True)
        ), f"Expected metadata under {prefix} before drop"
        return prefix

    keep_prefix = table_prefix("to_keep")
    purge_prefix = table_prefix("to_purge")

    node.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace}.to_keep` SETTINGS allow_database_iceberg=1"
    )
    node.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace}.to_purge` SETTINGS allow_database_iceberg=1, data_lake_delete_data_on_drop=1"
    )

    table_names = [t[1] for t in catalog.list_tables(namespace)]
    assert "to_keep" not in table_names
    assert "to_purge" not in table_names

    assert list(
        minio_client.list_objects("warehouse-rest", prefix=keep_prefix, recursive=True)
    ), f"Expected objects under {keep_prefix} to survive a drop without purge"

    remaining = [
        o.object_name
        for o in minio_client.list_objects("warehouse-rest", prefix=purge_prefix, recursive=True)
    ]
    assert not remaining, f"Expected purge to remove objects under {purge_prefix}, found: {remaining}"


def test_create_if_not_exists_with_engine_over_leftover_metadata(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"test_ns_leftover_{uuid.uuid4().hex[:8]}"
    engine = (
        f"IcebergS3('http://minio1:9001/warehouse-rest/{namespace}/t/', "
        f"'{minio_access_key}', '{minio_secret_key}')"
    )
    settings = {
        "allow_database_iceberg": 1,
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
    }

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    node.query(
        f"CREATE TABLE {CATALOG_NAME}.`{namespace}.t` (id Int64) ENGINE = {engine}",
        settings=settings,
    )
    node.query(f"DROP TABLE {CATALOG_NAME}.`{namespace}.t`", settings=settings)

    # Leftover metadata makes `IF NOT EXISTS` a no-op, so `AS SELECT` must not insert.
    node.query(
        f"CREATE TABLE IF NOT EXISTS {CATALOG_NAME}.`{namespace}.t` (id Int64) "
        f"ENGINE = {engine} AS SELECT 1 AS id",
        settings=settings,
    )
    assert node.query(f"EXISTS TABLE {CATALOG_NAME}.`{namespace}.t`", settings=settings) == "0\n"


def test_system_tables_metadata_unresolvable_does_not_abort_scan(started_cluster):
    """
    Regression test for https://github.com/ClickHouse/ClickHouse/issues/110032.

    When a table's metadata is unresolvable, a system.tables scan of the whole
    DataLakeCatalog database must not abort (with database_datalake_require_metadata_access=1)
    nor silently drop the table (with =0). Either way the table stays listed by name, with
    default/empty values for the storage-dependent columns.
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace = f"{root_namespace}_test_unresolvable"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    table_name = "broken_table"
    create_table(catalog, namespace, table_name)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    ## Simulate a per-table metadata resolution failure (throws).
    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")

    try:
        for require in (1, 0):
            settings = (
                f"SETTINGS show_data_lake_catalogs_in_system_tables = 1, "
                f"database_datalake_require_metadata_access = {require}"
            )

            ## Name-only fast path always worked; still lists the table.
            result = node.query(
                f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' {settings}"
            )
            assert table_name in result, f"name-only path, require={require}"

            ## The whole-database scan requesting a storage-dependent column must NOT abort
            ## and must NOT drop the table -- it is kept with an empty engine.
            result = node.query(
                f"SELECT name, engine FROM system.tables WHERE database = '{CATALOG_NAME}' {settings}"
            )
            assert table_name in result, f"full scan, require={require}"

            result = node.query(
                f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' {settings}"
            )
            assert int(result.strip()) >= 1, f"count, require={require}"

            ## total_rows (a per-column stat that needs the opened storage) is defaulted, not fatal.
            result = node.query(
                f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' "
                f"AND total_rows IS NULL {settings}"
            )
            assert int(result.strip()) >= 1, f"total_rows default, require={require}"

            ## parameterized_view_parameters needs the opened storage too. Selecting it alongside
            ## other columns must keep the column aligned (defaulted to an empty array), not abort.
            result = node.query(
                f"SELECT name, parameterized_view_parameters FROM system.tables "
                f"WHERE database = '{CATALOG_NAME}' {settings}"
            )
            assert table_name in result, f"parameterized_view_parameters scan, require={require}"

            result = node.query(
                f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' "
                f"AND empty(parameterized_view_parameters) {settings}"
            )
            assert int(result.strip()) >= 1, f"parameterized_view_parameters default, require={require}"

            ## create_table_query / engine_full / as_select re-enter the catalog metadata query
            ## for a null-storage row. Selecting them must not re-throw and abort the scan; the
            ## columns are defaulted to empty strings for the unresolvable table.
            result = node.query(
                f"SELECT name, create_table_query, engine_full, as_select FROM system.tables "
                f"WHERE database = '{CATALOG_NAME}' {settings}"
            )
            assert table_name in result, f"create_table_query scan, require={require}"

            result = node.query(
                f"SELECT count() FROM system.tables WHERE database = '{CATALOG_NAME}' "
                f"AND create_table_query = '' AND engine_full = '' AND as_select = '' {settings}"
            )
            assert int(result.strip()) >= 1, f"create_table_query default, require={require}"

            ## SHOW CREATE TABLE is served by InterpreterShowCreateQuery, a different code path
            ## from the system.tables column filler above. It answers from catalog metadata and
            ## must not fail because the storage object cannot be opened.
            result = node.query(
                f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace}.{table_name}` {settings}"
            )
            assert table_name in result, f"SHOW CREATE TABLE, require={require}"
            assert (
                "Injected metadata resolution failure" not in result
            ), f"SHOW CREATE TABLE leaked the resolution error, require={require}"
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")

    ## Direct access to the broken table still surfaces the error (query_and_get_error already
    ## asserts the query failed; here we check it is the injected metadata failure).
    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")
    try:
        assert "Injected metadata resolution failure" in node.query_and_get_error(
            f"SELECT * FROM {CATALOG_NAME}.`{namespace}.{table_name}` "
            f"SETTINGS database_datalake_require_metadata_access = 1"
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


def test_rename_database_does_not_load_catalog_tables(started_cluster):
    """
    Regression test for https://github.com/ClickHouse/ClickHouse/issues/131423.

    The incremental refreshable view source check of `RENAME DATABASE` must not load the
    catalog tables, so an unresolvable table must not replace the `NOT_IMPLEMENTED` error.
    """
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    db_name = f"iceberg_rename_{uuid.uuid4().hex}"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    create_table(catalog, namespace, "broken_table")

    create_clickhouse_iceberg_database(started_cluster, node, db_name)

    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")
    try:
        error = node.query_and_get_error(
            f"RENAME DATABASE {db_name} TO {db_name}_new",
            settings={"database_datalake_require_metadata_access": 1},
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")

    assert "NOT_IMPLEMENTED" in error, error
    assert "Injected metadata resolution failure" not in error, error

    node.query(f"DROP DATABASE {db_name}")


def test_merge_over_datalake_with_unresolvable_table_does_not_hang(started_cluster):
    """
    Regression test for the StorageMerge consumer of DatabaseDataLake::getTablesIterator.

    Only system.tables (getTablesIteratorWithHint) keeps a row with a null storage object
    for a table whose metadata is unresolvable. Every other consumer -- StorageMerge in
    particular -- dereferences the storage object of every iterated row unconditionally
    (ReadFromMerge::getSelectedTables skips null storage with `continue` without advancing
    the iterator, so it would loop forever; traverseTablesUntil callers such as
    supportsPrewhere / totalRows deref the table directly). getTablesIterator therefore must
    NOT yield null-storage rows: it propagates the error when
    database_datalake_require_metadata_access=1 and drops the unresolved table otherwise.

    A SELECT through a Merge table over the catalog with one broken table must fail cleanly
    or return only the resolvable tables' rows, never hang or crash during planning.
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace = f"{root_namespace}_test_merge_unresolvable"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    table_name = "broken_table"
    create_table(catalog, namespace, table_name)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    ## An explicitly-created Merge table with a declared structure skips schema inference, so a
    ## SELECT through it reaches ReadFromMerge::getSelectedTables directly -- the read path the
    ## bot flagged, where a null-storage iterator row would spin forever (`if (!storage)
    ## continue;` never advances the iterator). (The merge() table function cannot exercise this
    ## because it forces schema inference first, which resolves/errors before the read path.)
    node.query("DROP TABLE IF EXISTS default.merge_over_datalake")
    node.query(
        f"CREATE TABLE default.merge_over_datalake (symbol Nullable(String)) "
        f"ENGINE = Merge('{CATALOG_NAME}', '.*broken_table.*')"
    )

    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")

    ## Pre-fix, getTablesIterator handed StorageMerge a null-storage iterator row for the
    ## broken table; ReadFromMerge::getSelectedTables then spun forever (`if (!storage)
    ## continue;` never advances the iterator), so the SELECT hung. With the fix that row is
    ## never yielded to StorageMerge -- the error is propagated (require_metadata_access
    ## defaults to 1 in the storage context) instead. Either way the query must COMPLETE
    ## within the timeout (a hang would trip the timeout and fail the test) and the server
    ## must survive. A generous-but-bounded timeout converts the pre-fix hang into a clean
    ## test failure rather than hanging the whole job.
    def run_merge_select(require):
        ## Completes (error or result) within the timeout == no infinite loop; return the
        ## outcome text for a sanity assertion. A hang raises and fails the test.
        try:
            return node.query(
                "SELECT count() FROM default.merge_over_datalake "
                f"SETTINGS database_datalake_require_metadata_access = {require}",
                timeout=60,
            ).strip()
        except QueryRuntimeException as e:
            return str(e)

    try:
        for require in (1, 0):
            outcome = run_merge_select(require)
            ## Either a clean numeric result (unresolved table dropped -> 0 rows) or the
            ## injected metadata error -- never a hang, never a crash/LOGICAL_ERROR.
            assert (
                outcome.isdigit()
                or "Injected metadata resolution failure" in outcome
                or "metadata" in outcome
            ), f"require={require}: {outcome}"
            assert "LOGICAL_ERROR" not in outcome, f"require={require}: {outcome}"

            ## Server is still alive (i.e. no crash from a null-storage deref).
            assert node.query("SELECT 1").strip() == "1", f"require={require}"
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")
        node.query("DROP TABLE IF EXISTS default.merge_over_datalake")

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


def test_merge_reads_the_snapshot_it_inferred_from(started_cluster):
    """`merge()` looks its tables up again for the read, and each catalog lookup builds a new storage
    object. The read, including the row policy, must still use the snapshot the structure was inferred from."""
    node = started_cluster.instances["node1"]
    namespace = f"merge_snapshot_{uuid.uuid4().hex}"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    schema = Schema(NestedField(field_id=1, name="k", field_type=LongType(), required=False))
    table = create_table(catalog, namespace, "t", schema, PartitionSpec(), SortOrder())
    table.append(pa.Table.from_pylist([{"k": 7}, {"k": -1}]))
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    policy = f"merge_snapshot_policy ON {CATALOG_NAME}.`{namespace}.t`"
    node.query(f"CREATE ROW POLICY {policy} USING k > 0 TO ALL")

    # The failpoint sleeps 10 seconds before each catalog fetch, and the line is logged before each one,
    # so the second line means the fetch of the structure inference is done and the next one is pending.
    node.query("SYSTEM ENABLE FAILPOINT lightweight_show_tables")
    try:
        request = node.get_query_request(
            f"SELECT sum(k) FROM merge('{CATALOG_NAME}', '^{namespace}[.]t$')", timeout=300
        )
        node.wait_for_log_line(f"Get table information for table {namespace}.t", timeout=60, repetitions=2)
        with catalog.load_table(f"{namespace}.t").update_schema() as update:
            update.rename_column("k", "v")
    finally:
        node.query("SYSTEM DISABLE FAILPOINT lightweight_show_tables")

    assert request.get_answer().strip() == "7"
    node.query(f"DROP ROW POLICY {policy}")
    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


def test_delete_on_lazy_initialized_table(started_cluster):
    """
    Regression test for https://github.com/ClickHouse/ClickHouse/issues/96806.

    Tables in a DataLakeCatalog database use lazy metadata initialization
    (lazy_init=true), meaning the DataLake metadata is not loaded at table
    construction time.  Prior to the fix, running ALTER TABLE ... DELETE (or
    DELETE FROM ...) as the very first operation on such a table -- before any
    SELECT had a chance to trigger metadata initialization -- resulted in a
    LOGICAL_ERROR: 'Metadata is not initialized'.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_delete_lazy_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node, root_namespace, table_name, "(x String)"
    )

    # Insert rows without any prior SELECT so that metadata starts uninitialized.
    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('keep');",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    node.query(
        f"INSERT INTO {CATALOG_NAME}.`{root_namespace}.{table_name}` VALUES ('delete_me');",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    # Run ALTER TABLE DELETE without a prior SELECT.  This is exactly the query
    # that triggered LOGICAL_ERROR: 'Metadata is not initialized' before the fix.
    node.query(
        f"ALTER TABLE {CATALOG_NAME}.`{root_namespace}.{table_name}` DELETE WHERE x = 'delete_me';",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    # Also exercise the DELETE FROM syntax (InterpreterDeleteQuery path).
    node.query(
        f"DELETE FROM {CATALOG_NAME}.`{root_namespace}.{table_name}` WHERE x = 'keep';",
        settings={"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )

    assert node.query(f"SELECT count() FROM {CATALOG_NAME}.`{root_namespace}.{table_name}`") == "0\n"


def test_writes_schema_evolution(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_schema_evolution_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String, y Int32)")

    node.query(f"INSERT INTO {table_ref} VALUES ('123', 1);", settings=write_settings)

    node.query(f"ALTER TABLE {table_ref} ADD COLUMN z Nullable(String);", settings=write_settings)
    assert "z" in node.query(f"DESCRIBE TABLE {table_ref}", settings=write_settings)
    assert node.query(f"SELECT x, y, z FROM {table_ref} ORDER BY ALL", settings=write_settings) == "123\t1\t\\N\n"

    node.query(f"INSERT INTO {table_ref} VALUES ('456', 2, 'hello');", settings=write_settings)
    assert (
        node.query(f"SELECT x, y, z FROM {table_ref} ORDER BY ALL", settings=write_settings)
        == "123\t1\t\\N\n456\t2\thello\n"
    )

    node.query(f"ALTER TABLE {table_ref} RENAME COLUMN z TO w;", settings=write_settings)
    assert "w" in node.query(f"DESCRIBE TABLE {table_ref}", settings=write_settings)
    assert (
        node.query(f"SELECT x, y, w FROM {table_ref} ORDER BY ALL", settings=write_settings)
        == "123\t1\t\\N\n456\t2\thello\n"
    )


def test_writes_schema_evolution_concurrent_add_columns(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_schema_evolution_concurrent_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String, y Int32)")

    node.query(f"INSERT INTO {table_ref} VALUES ('123', 1);", settings=write_settings)

    # Concurrent ADD COLUMN commits must contend on the REST catalog to surface
    # the commit-conflict/retry race. A handful of concurrent writers is enough
    # to interleave; the original count of 10 just multiplied catalog round-trips.
    num_columns = 4

    def add_column(idx):
        node.query(
            f"ALTER TABLE {table_ref} ADD COLUMN col_{idx} Nullable(String);",
            settings=write_settings,
        )

    with ThreadPoolExecutor(max_workers=num_columns) as executor:
        list(executor.map(add_column, range(num_columns)))

    description = node.query(f"DESCRIBE TABLE {table_ref}", settings=write_settings)
    for idx in range(num_columns):
        assert f"col_{idx}" in description, f"col_{idx} missing from:\n{description}"

    columns = [line.split("\t")[0] for line in description.strip().split("\n")]
    assert sorted(columns) == sorted(["x", "y"] + [f"col_{idx}" for idx in range(num_columns)])

    select_cols = ", ".join(["x", "y"] + [f"col_{idx}" for idx in range(num_columns)])
    expected = "123\t1" + "\t\\N" * num_columns + "\n"
    assert node.query(f"SELECT {select_cols} FROM {table_ref} ORDER BY ALL", settings=write_settings) == expected


def test_writes_schema_evolution_catalog_error(started_cluster):
    """Only `409 Conflict` from the schema update is retried with the current schema.

    Any other catalog error must reach the user as is, instead of being retried until
    `ALTER` gives up with "Too many unsuccessed retries".
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_schema_evolution_catalog_error_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")

    node.query("SYSTEM ENABLE FAILPOINT rest_catalog_update_schema_http_error")
    try:
        error = node.query_and_get_error(
            f"ALTER TABLE {table_ref} ADD COLUMN y Nullable(String);", settings=write_settings
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT rest_catalog_update_schema_http_error")

    assert "Injecting fault when updating schema" in error, error
    assert "Too many unsuccessed retries" not in error, error


def test_writes_schema_evolution_lost_commit_response(started_cluster):
    """The schema update commit is not replayed when its response is lost.

    The failpoint breaks the connection after the whole request has reached the catalog, which is
    a retriable network error at the HTTP layer. A replayed commit could hit `409 Conflict` from the
    first one and make `ALTER` retry against the already updated schema, failing with "already exists".
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_schema_evolution_lost_commit_response_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")

    # A one-shot failpoint: a retry at the HTTP layer would send the request again and succeed
    # or fail with an unrelated error, so the injected error only reaches the user when the commit
    # is sent once.
    node.query("SYSTEM ENABLE FAILPOINT rest_catalog_lose_request_response")
    try:
        error = node.query_and_get_error(
            f"ALTER TABLE {table_ref} ADD COLUMN y Nullable(String);", settings=write_settings
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT rest_catalog_lose_request_response")

    assert "Injected connection failure after sending the REST catalog request" in error, error
    assert "already exists" not in error, error


def test_gcs(started_cluster):
    node = started_cluster.instances["node1"]

    node.query("SYSTEM ENABLE FAILPOINT database_iceberg_gcs")
    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME};")

    with pytest.raises(Exception) as err:
        node.query(
            f"""
            CREATE DATABASE {CATALOG_NAME}
            ENGINE = DataLakeCatalog('{BASE_URL}', 'gcs', 'dummy')
            SETTINGS
                catalog_type = 'rest',
                warehouse = 'demo',
            """,
            settings={"allow_database_iceberg": 1},
        )
        assert "Google cloud storage converts to S3" in str(err.value)


def test_invalid_auth_header_format(started_cluster):
    node = started_cluster.instances["node1"]

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME};")
    with pytest.raises(Exception) as err:
        node.query(
            f"""
            SET allow_database_iceberg = 1;
            CREATE DATABASE {CATALOG_NAME}
            ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', 'dummy')
            SETTINGS
                catalog_type = 'rest',
                warehouse = 'demo',
                auth_header = 'wrong.header'
            """
        )
    assert "Invalid auth header format" in str(err.value)


def test_writes_mutate_update(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_mutate_update_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String, y Int32)")

    node.query(f"INSERT INTO {table_ref} VALUES ('123', 1);", settings=write_settings)
    node.query(f"INSERT INTO {table_ref} VALUES ('456', 2);", settings=write_settings)
    node.query(f"INSERT INTO {table_ref} VALUES ('999', 3);", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "123\t1\n456\t2\n999\t3\n"

    node.query(f"ALTER TABLE {table_ref} UPDATE x = '777' WHERE x = '123';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "456\t2\n777\t1\n999\t3\n"

    node.query(f"ALTER TABLE {table_ref} UPDATE x = 'goshan dr' WHERE x = '777';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "456\t2\n999\t3\ngoshan dr\t1\n"

    node.query(f"ALTER TABLE {table_ref} UPDATE x = 'pudge1000-7' WHERE y = 2;", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "999\t3\ngoshan dr\t1\npudge1000-7\t2\n"


def test_writes_mutate_delete(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_mutate_delete_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, root_namespace, table_name, "(x String)")

    # DELETE on empty table is a no-op.
    node.query(f"ALTER TABLE {table_ref} DELETE WHERE x = 'pudge1000-7';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == ""

    node.query(f"INSERT INTO {table_ref} VALUES ('123');", settings=write_settings)
    node.query(f"INSERT INTO {table_ref} VALUES ('456');", settings=write_settings)
    node.query(f"INSERT INTO {table_ref} VALUES ('789'), ('890'), ('999');", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "123\n456\n789\n890\n999\n"

    # No-match DELETE keeps the table intact.
    node.query(f"ALTER TABLE {table_ref} DELETE WHERE x = 'pudge1000-7';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "123\n456\n789\n890\n999\n"

    node.query(f"ALTER TABLE {table_ref} DELETE WHERE x = '789';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "123\n456\n890\n999\n"

    # Lightweight DELETE syntax should work identically against catalog tables.
    node.query(f"DELETE FROM {table_ref} WHERE x = '123';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "456\n890\n999\n"

    node.query(f"ALTER TABLE {table_ref} DELETE WHERE x = '999';", settings=write_settings)
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "456\n890\n"


def test_writes_table_statistics_ndv_rejected(started_cluster):
    # A REST catalog commits the table metadata itself, so every commit with the setting on throws before it writes a file.
    node = started_cluster.instances["node1"]

    test_ref = f"test_writes_table_statistics_ndv_rejected_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"
    write_settings = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    # `create_clickhouse_iceberg_table` cannot express PARTITION BY, which sits between ENGINE and SETTINGS.
    node.query(
        f"""
        CREATE TABLE {table_ref} (x String, y Int32)
        ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')
        PARTITION BY y
        """,
        settings={"allow_experimental_database_iceberg": 1, "write_full_path_in_iceberg_metadata": 1},
    )
    node.query(f"INSERT INTO {table_ref} VALUES ('a', 1);", settings=write_settings)
    node.query(f"INSERT INTO {table_ref} VALUES ('b', 1);", settings=write_settings)

    def table_state():
        table = catalog.load_table(f"{root_namespace}.{table_name}")
        files = sorted(list_s3_objects(started_cluster.minio_client, "warehouse-rest", f"{table_name}/"))
        return table.metadata_location, table.metadata.current_snapshot_id, files

    state_before = table_state()
    statistics_settings = {
        **write_settings,
        "iceberg_write_table_statistics_ndv": 1,
        "allow_experimental_iceberg_compaction": 1,
        "iceberg_manifest_min_count_to_compact": 1,
    }
    for query in [
        f"INSERT INTO {table_ref} VALUES ('c', 2)",
        f"ALTER TABLE {table_ref} DELETE WHERE x = 'a'",
        f"OPTIMIZE TABLE {table_ref} MANIFEST",
        f"ALTER TABLE {table_ref} DROP PARTITION 1",
    ]:
        with pytest.raises(QueryRuntimeException) as exc_info:
            node.query(query, settings=statistics_settings)
        assert "Setting `iceberg_write_table_statistics_ndv` is not supported" in str(exc_info.value), str(exc_info.value)

    assert table_state() == state_before
    assert node.query(f"SELECT * FROM {table_ref} ORDER BY ALL") == "a\t1\nb\t1\n"


def test_iceberg_file_progress_callback(started_cluster):
    """
    Regression test for the `IcebergIterator::next` file-progress callback wiring (PR #105413).

    `IcebergIterator` stored a `FileProgressCallback` but never invoked it, so the
    per-query `Progress.total_bytes_to_read` stayed at zero for Iceberg scans and
    the progress bar showed no estimate. The fix invokes the callback with the data
    file size for every object info returned. The assertion below uses the
    `FileProgressCallbackInvocations` ProfileEvent, which is incremented inside the
    callback lambda installed by `TCPHandler::setFileProgressCallback`, so removing
    the `callback(...)` call in `IcebergIterator::next` makes this event stay at
    zero for the test query.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_progress_callback_{uuid.uuid4().hex[:8]}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root_namespace)

    table = create_table(
        catalog,
        root_namespace,
        table_name,
        DEFAULT_SCHEMA,
        PartitionSpec(),
        DEFAULT_SORT_ORDER,
    )

    # Append a small but non-empty batch so the iterator returns a data-file entry.
    num_rows = 50
    data = [generate_record() for _ in range(num_rows)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    # `node.query` uses native TCP, the only protocol path where
    # `setFileProgressCallback` is currently wired. `SELECT *` with `FORMAT Null`
    # forces a full scan: the metadata-only `SELECT count()` path resolves the row
    # count from manifest statistics and bypasses the data-file iterator.
    query_id = f"iceberg_progress_callback_{uuid.uuid4().hex}"
    node.query(
        f"SELECT * FROM {CATALOG_NAME}.`{root_namespace}.{table_name}` FORMAT Null",
        query_id=query_id,
    )

    node.query("SYSTEM FLUSH LOGS")

    # `FileProgressCallbackInvocations` is incremented inside the lambda installed
    # by `TCPHandler::setFileProgressCallback`. For an Iceberg-table scan it can
    # only fire from `IcebergIterator::next` (the generic
    # `StorageObjectStorageSource::KeysIterator` path is replaced by
    # `IcebergIterator` for Iceberg storage), so a non-zero value proves the
    # iterator's `callback(FileProgress(...))` invocation was executed.
    profile_event_value = node.query(
        f"""
        SELECT ProfileEvents['FileProgressCallbackInvocations']
        FROM system.query_log
        WHERE query_id = '{query_id}' AND type = 'QueryFinish'
        ORDER BY event_time_microseconds DESC
        LIMIT 1
        """
    ).strip()
    assert profile_event_value, (
        f"`system.query_log` has no `QueryFinish` row for query_id={query_id}."
    )
    file_progress_callback_invocations = int(profile_event_value)
    assert file_progress_callback_invocations > 0, (
        f"Expected `FileProgressCallbackInvocations` > 0 from the Iceberg scan, "
        f"got {file_progress_callback_invocations}. "
        f"`IcebergIterator::next` did not invoke the file-progress callback "
        f"(regression of PR #105413 wiring)."
    )


def test_namespace_two_part_name_resolution(started_cluster):
    """
    A two-part name `X.T` in a table expression is read as table `T` of database `X`; the
    current-database reading (table `X.T`) is tried too only when the current database
    supports table namespaces and `X` is not `system`. Database `X` must exist, and both
    existing is an error unless the user can access only one of them. SQL stored in
    definitions (views, materialized views, row policies, mutations, `ALIAS` columns, projections,
    constraints, `TTL` expressions, SQL function bodies) always reads `X.T` as table `T` of database `X`,
    except in the query argument of a table function such as `view` or `eval`.
    """
    node = started_cluster.instances["node1"]
    on = {"enable_table_namespaces": 1}

    test_ref = f"test_ns_two_part_{uuid.uuid4().hex[:8]}"
    F, F_IN, F_ID, F_MAP = (f"{name}_{test_ref}" for name in ("f", "f_in", "f_id", "f_map"))
    X = f"ns_{test_ref}"
    T = "priority_table"
    P = "policy_table"
    J = "join_table"
    T2 = f"t2_{test_ref}"
    V, V2, MV = f"v_{test_ref}", f"v2_{test_ref}", f"mv_{test_ref}"
    VF, VE = f"vf_{test_ref}", f"ve_{test_ref}"
    A = f"a_{test_ref}"
    PR, C = f"pr_{test_ref}", f"c_{test_ref}"
    TT = f"tt_{test_ref}"
    policy = f"pol_{test_ref}"
    policy_user = f"u_policy_{test_ref}"

    catalog = load_catalog_impl(started_cluster)

    catalog.create_namespace(X)
    iceberg_table = create_table(catalog, X, T)

    data = [generate_record() for _ in range(5)]
    df = pa.Table.from_pylist(data)
    iceberg_table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    query = f"USE {CATALOG_NAME}; SELECT count() FROM {X}.{T}"

    # row 1: no database X
    _, err = node.query_and_get_answer_with_error(query, settings=on)
    assert "UNKNOWN_DATABASE" in err, f"no database X, setting on: {err}"
    _, err = node.query_and_get_answer_with_error(query)
    assert "UNKNOWN_DATABASE" in err, f"no database X, setting off: {err}"

    node.query(f"CREATE DATABASE `{X}`")
    try:
        # `system.*` names are never read from the catalog's current-database reading
        try:
            catalog.create_namespace("system")
        except NamespaceAlreadyExistsError:
            pass
        system_one = create_table(catalog, "system", "one")
        create_table(catalog, "system", "columns")
        system_one.append(pa.Table.from_pylist([generate_record() for _ in range(5)]))

        result = int(node.query(f"USE {CATALOG_NAME}; SELECT count() FROM system.one", settings=on))
        assert result == 1, f"system.one must be the ClickHouse table, got {result}"
        for name in ("`system.one`", f"{CATALOG_NAME}.system.one"):
            result = int(node.query(f"USE {CATALOG_NAME}; SELECT count() FROM {name}", settings=on))
            assert result == 5, f"{name} must be the catalog table (5 rows), got {result}"

        # row 2: database X exists, X.T only in the catalog
        result = int(node.query(query, settings=on))
        assert result == 5, f"row 2, setting on: expected the catalog table (5 rows), got {result}"
        _, err = node.query_and_get_answer_with_error(query)
        assert "UNKNOWN_TABLE" in err, f"catalog-only X.T, setting off: {err}"

        # non-SELECT statements keep the database reading
        assert node.query(f"USE {CATALOG_NAME}; EXISTS TABLE {X}.{T}", settings=on).strip() == "0"
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; DESCRIBE TABLE {X}.{T}", settings=on
        )
        assert "UNKNOWN_TABLE" in err, f"DESCRIBE must not fall back to the catalog: {err}"
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; INSERT INTO {X}.{T} VALUES (NULL, 'AAPL', 193.24, 193.31, tuple('bot'))",
            settings={
                **on,
                "allow_insert_into_iceberg": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
        )
        assert "UNKNOWN_TABLE" in err, f"INSERT must not fall back to the catalog: {err}"

        # stored definitions read `X.T` as database `X`, table `T`
        node.query(f"CREATE TABLE default.{T2} (symbol Nullable(String)) ENGINE = MergeTree ORDER BY tuple()")
        node.query(f"INSERT INTO default.{T2} VALUES ('kek'), ('kek')")
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; CREATE VIEW default.{V2} AS SELECT * FROM {X}.{T}", settings=on
        )
        assert "UNKNOWN_TABLE" in err, f"view body must not read the catalog table: {err}"
        node.query(f"USE {CATALOG_NAME}; CREATE VIEW default.{V2} AS SELECT * FROM `{X}.{T}`", settings=on)
        result = int(node.query(f"SELECT count() FROM default.{V2}", settings=on))
        assert result == 5, f"quoted name in a view body must be the catalog table (5 rows), got {result}"

        # the body of a SQL function is stored SQL too
        node.query(f"CREATE FUNCTION {F} AS () -> (SELECT count() FROM {X}.{T})")
        _, err = node.query_and_get_answer_with_error(f"USE {CATALOG_NAME}; SELECT {F}()", settings=on)
        assert "UNKNOWN_TABLE" in err, f"SQL function body must not read the catalog table: {err}"

        # the query argument of a table function in a view body is a part of the reading query, so it keeps the current-database reading
        on_eval = {**on, "enable_eval_table_function": 1}
        node.query(
            f"USE {CATALOG_NAME}; CREATE VIEW default.{VF} AS SELECT * FROM view(SELECT * FROM {X}.{T})",
            settings=on,
        )
        result = int(node.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{VF}", settings=on))
        assert result == 5, f"view over `view` must read the catalog table (5 rows), got {result}"
        node.query(
            f"USE {CATALOG_NAME}; CREATE VIEW default.{VE} AS SELECT * FROM eval('SELECT * FROM {X}.{T}')",
            settings=on_eval,
        )
        result = int(node.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{VE}", settings=on_eval))
        assert result == 5, f"view over `eval` must read the catalog table (5 rows), got {result}"
        for name in (VF, VE):
            node.query(f"DROP VIEW default.{name}")

        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; ALTER TABLE default.{T2} DELETE WHERE symbol IN {X}.{T}", settings=on
        )
        assert "UNKNOWN_IDENTIFIER" in err, f"mutation must not read the catalog table: {err}"
        mutations = node.query(
            f"SELECT count() FROM system.mutations WHERE database = 'default' AND table = '{T2}'"
        ).strip()
        assert mutations == "0", f"rejected mutation must not be left in system.mutations: {mutations}"

        node.query(f"CREATE TABLE `{X}`.{T} (id UInt64) ENGINE = Memory")
        node.query(f"INSERT INTO `{X}`.{T} VALUES (1), (2), (3)")

        # row 3: X.T in both the database and the catalog
        _, err = node.query_and_get_answer_with_error(query, settings=on)
        assert "AMBIGUOUS_IDENTIFIER" in err, f"both readings exist, setting on: {err}"
        result = int(node.query(query))
        assert result == 3, f"row 3, setting off: expected the database table (3 rows), got {result}"

        # a SQL function body reads the database table, also on the right of `IN`
        result = int(node.query(f"USE {CATALOG_NAME}; SELECT {F}()", settings=on))
        assert result == 3, f"SQL function body: expected the database table (3 rows), got {result}"
        node.query(f"CREATE FUNCTION {F_IN} AS (y) -> y IN {X}.{T}")
        result = int(node.query(f"USE {CATALOG_NAME}; SELECT {F_IN}(1)", settings=on))
        assert result == 1, f"IN table in a SQL function body: expected the database table, got {result}"
        # an ordinary argument is a part of the calling query and keeps its reading
        node.query(f"CREATE FUNCTION {F_ID} AS (v) -> v")
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT {F_ID}((SELECT count() FROM {X}.{T}))", settings=on
        )
        assert "AMBIGUOUS_IDENTIFIER" in err, f"argument of a SQL function, setting on: {err}"
        # a lambda argument is expanded inside the body, so it is read as written
        node.query(f"CREATE FUNCTION {F_MAP} AS (g, arr) -> arrayMap(g, arr)")
        result = node.query(
            f"USE {CATALOG_NAME}; SELECT {F_MAP}(y -> y IN {X}.{T}, [1, 100])", settings=on
        ).strip()
        assert result == "[1,0]", f"lambda argument of a SQL function: expected the database table, got {result}"
        # a CTE first reached through the function keeps that reading for its later use
        result = node.query(
            f"USE {CATALOG_NAME}; WITH t AS (SELECT id FROM {X}.{T}) SELECT {F_MAP}(y -> y IN t, [1, 100]), 1 IN t",
            settings=on,
        ).strip()
        assert result == "[1,0]\t1", f"CTE reached through a SQL function: expected the database table, got {result}"

        # the ambiguity is reported only to a user who can see both candidates
        other = f"{CATALOG_NAME}.`system.one`"
        grants = {
            "catalog": f"GRANT SELECT ON {CATALOG_NAME}.`{X}.{T}` TO {{user}}",
            "database": f"GRANT SELECT ON `{X}`.{T} TO {{user}}; GRANT SELECT ON {other} TO {{user}}",
            "neither": f"GRANT SELECT ON {other} TO {{user}}",
        }
        for kind, grant in grants.items():
            user = f"u_{kind}_{test_ref}"
            node.query(f"DROP USER IF EXISTS {user}")
            node.query(f"CREATE USER {user} IDENTIFIED WITH no_password")
            node.query(grant.format(user=user))
        result = int(node.query(query, settings=on, user=f"u_catalog_{test_ref}"))
        assert result == 5, f"only the catalog table visible: expected 5 rows, got {result}"
        result = int(node.query(query, settings=on, user=f"u_database_{test_ref}"))
        assert result == 3, f"only the database table visible: expected 3 rows, got {result}"
        _, err = node.query_and_get_answer_with_error(query, settings=on, user=f"u_neither_{test_ref}")
        assert "ACCESS_DENIED" in err, f"no candidate visible: {err}"

        columns = node.query(f"USE {CATALOG_NAME}; SHOW COLUMNS FROM {CATALOG_NAME}.{X}.{T}", settings=on)
        assert "symbol" in columns, f"SHOW COLUMNS must list the table columns: {columns}"

        # a projection and a constraint read `X.T` as the database table; the catalog table has no `id`
        sync = {**on, "async_insert": 0}
        node.query(
            f"USE {CATALOG_NAME}; CREATE TABLE default.{PR} (id UInt64, "
            f"PROJECTION pr (SELECT id WHERE id IN (SELECT id FROM {X}.{T}) ORDER BY id)) "
            f"ENGINE = MergeTree ORDER BY id",
            settings=on,
        )
        node.query(f"USE {CATALOG_NAME}; INSERT INTO default.{PR} VALUES (1), (10)", settings=sync)
        result = node.query(
            f"USE {CATALOG_NAME}; SELECT groupArray(id) FROM mergeTreeProjection(default, {PR}, pr)", settings=on
        ).strip()
        assert result == "[1]", f"projection must filter by the database table, got {result}"

        node.query(
            f"USE {CATALOG_NAME}; CREATE TABLE default.{C} (id UInt64, "
            f"CONSTRAINT c CHECK id IN (SELECT id FROM {X}.{T})) ENGINE = MergeTree ORDER BY id",
            settings=on,
        )
        node.query(f"USE {CATALOG_NAME}; INSERT INTO default.{C} VALUES (1)", settings=sync)
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; INSERT INTO default.{C} VALUES (10)", settings=sync
        )
        assert "VIOLATED_CONSTRAINT" in err, f"constraint must check against the database table: {err}"
        result = int(
            node.query(
                f"USE {CATALOG_NAME}; SELECT count() FROM default.{C} WHERE id = 1 OR id = 5",
                settings={**on, "convert_query_to_cnf": 1, "optimize_using_constraints": 1},
            )
        )
        assert result == 1, f"constraint optimization must read the database table, got {result}"

        # a `TTL` reads `X.T` as the database table on `INSERT`, `ALTER` and merge; its analysis uses
        # the server settings, so the subquery carries the setting itself
        node.query(
            f"USE {CATALOG_NAME}; CREATE TABLE default.{TT} (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id "
            f"TTL d + INTERVAL 1 DAY WHERE id IN (SELECT id FROM {X}.{T} SETTINGS enable_table_namespaces = 1)",
            settings=on,
        )
        node.query(
            f"USE {CATALOG_NAME}; INSERT INTO default.{TT} VALUES (1, '2000-01-01 00:00:00'), (10, '2000-01-01 00:00:00')",
            settings=sync,
        )
        node.query(f"USE {CATALOG_NAME}; ALTER TABLE default.{TT} ADD COLUMN x UInt8", settings=on)
        node.query(f"USE {CATALOG_NAME}; OPTIMIZE TABLE default.{TT} FINAL", settings=on)
        result = node.query(f"SELECT groupArray(id) FROM (SELECT id FROM default.{TT} ORDER BY id)").strip()
        assert result == "[10]", f"TTL must delete by the database table, got {result}"
        node.query(f"DROP TABLE default.{TT}")

        node.query(f"DROP TABLE {CATALOG_NAME}.`{X}.{T}`")

        # row 4: X.T only in the database
        result = int(node.query(query, settings=on))
        assert result == 3, f"row 4, setting on: expected the database table (3 rows), got {result}"
        result = int(node.query(query))
        assert result == 3, f"row 4, setting off: expected the database table (3 rows), got {result}"

        node.query(f"DROP TABLE `{X}`.{T}")

        # row 5: X.T nowhere
        _, err = node.query_and_get_answer_with_error(query, settings=on)
        assert "UNKNOWN_TABLE" in err, f"X.T nowhere, setting on: {err}"
        _, err = node.query_and_get_answer_with_error(query)
        assert "UNKNOWN_TABLE" in err, f"X.T nowhere, setting off: {err}"

        # a view and a materialized view over `default.T2`, which also exists in the catalog
        try:
            catalog.create_namespace("default")
        except NamespaceAlreadyExistsError:
            pass
        create_table(catalog, "default", T2).append(pa.Table.from_pylist([generate_record() for _ in range(5)]))
        node.query(f"CREATE VIEW default.{V} AS SELECT * FROM {T2}")
        result = int(node.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{V}", settings=on))
        assert result == 2, f"view must read the database table (2 rows), got {result}"

        node.query(f"CREATE MATERIALIZED VIEW default.{MV} ENGINE = MergeTree ORDER BY tuple() AS SELECT * FROM {T2}")
        node.query(
            f"USE {CATALOG_NAME}; INSERT INTO default.{T2} VALUES ('kek')",
            settings={**on, "async_insert": 0},
        )
        result = int(node.query(f"SELECT count() FROM default.{MV}"))
        assert result == 1, f"materialized view must get the inserted row, got {result}"

        # a row policy reads `X.P` as the database table, which the user cannot access
        catalog_p = create_table(catalog, X, P)
        catalog_p.append(pa.Table.from_pylist([generate_record() for _ in range(5)]))
        node.query(f"CREATE TABLE `{X}`.{P} (symbol Nullable(String)) ENGINE = Memory")
        node.query(f"INSERT INTO `{X}`.{P} VALUES ('kek')")
        node.query(f"DROP USER IF EXISTS {policy_user}")
        node.query(f"CREATE USER {policy_user} IDENTIFIED WITH no_password")
        node.query(f"GRANT SELECT ON default.{T2} TO {policy_user}")
        node.query(f"GRANT SELECT ON {CATALOG_NAME}.`{X}.{P}` TO {policy_user}")
        node.query(
            f"CREATE ROW POLICY {policy} ON default.{T2} USING symbol IN (SELECT symbol FROM {X}.{P}) TO {policy_user}"
        )
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{T2}", settings=on, user=policy_user
        )
        assert "ACCESS_DENIED" in err, f"row policy must read the database table: {err}"
        # the catalog table would be printed as ON <catalog>.`X.P`
        assert f"ON {X}.{P}" in err, f"the missing grant must be on the database table: {err}"
        # the same policy enabling namespaces only inside its subquery: still the database table
        node.query(
            f"ALTER ROW POLICY {policy} ON default.{T2} USING symbol IN "
            f"(SELECT symbol FROM {X}.{P} SETTINGS enable_table_namespaces = 1)"
        )
        for outer in ({}, on):
            _, err = node.query_and_get_answer_with_error(
                f"USE {CATALOG_NAME}; SELECT count() FROM default.{T2}", settings=outer, user=policy_user
            )
            assert "ACCESS_DENIED" in err, f"nested SETTINGS, outer {outer}: {err}"
            assert f"ON {X}.{P}" in err, f"the missing grant must be on the database table: {err}"
        # the same for a table name directly on the right of IN
        node.query(f"ALTER ROW POLICY {policy} ON default.{T2} USING symbol IN {X}.{P}")
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{T2}", settings=on, user=policy_user
        )
        assert "ACCESS_DENIED" in err, f"IN table must read the database table: {err}"
        assert f"ON {X}.{P}" in err, f"the missing grant must be on the database table: {err}"

        # an `ALIAS` column reads `X.J` as the database table; the catalog table is not a `Join` table
        # (the second column does the same through a lambda)
        create_table(catalog, X, J)
        node.query(f"CREATE TABLE `{X}`.{J} (k String, v UInt64) ENGINE = Join(ANY, LEFT, k)")
        node.query(f"INSERT INTO `{X}`.{J} VALUES ('kek', 7)")
        node.query(
            f"CREATE TABLE default.{A} (symbol String, v UInt64 ALIAS joinGet({X}.{J}, 'v', symbol), "
            f"v2 UInt64 ALIAS arrayMap(x -> joinGet({X}.{J}, 'v', x), [symbol])[1]) "
            f"ENGINE = MergeTree ORDER BY tuple()"
        )
        node.query(f"INSERT INTO default.{A} VALUES ('kek')")
        for outer in ({}, on):
            result = node.query(f"USE {CATALOG_NAME}; SELECT v, v2 FROM default.{A}", settings=outer).strip()
            assert result == "7\t7", f"ALIAS column, outer {outer}: expected the database table, got {result}"
    finally:
        for name in (F, F_IN, F_ID, F_MAP):
            node.query(f"DROP FUNCTION IF EXISTS {name}")
        for name in (PR, C, TT):
            node.query(f"DROP TABLE IF EXISTS default.{name}")
        node.query(f"DROP TABLE IF EXISTS default.{A}")
        node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`{X}.{J}`")
        for kind in ("catalog", "database", "neither"):
            node.query(f"DROP USER IF EXISTS u_{kind}_{test_ref}")
        node.query(f"DROP ROW POLICY IF EXISTS {policy} ON default.{T2}")
        node.query(f"DROP USER IF EXISTS {policy_user}")
        for name in (V, V2, MV, VF, VE):
            node.query(f"DROP VIEW IF EXISTS default.{name}")
        node.query(f"DROP TABLE IF EXISTS default.{T2}")
        node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{T2}`")
        node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`{X}.{P}`")
        node.query(f"DROP DATABASE IF EXISTS `{X}`")
        node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`system.one`")
        node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`system.columns`")


def test_namespace_serialized_plan_reads_table_as_written(started_cluster):
    """
    A serialized query plan names a table as `db`.`table`; the receiving server reads it as
    written and does not also try it as table `db.table` of its current database.
    A cluster table function computes its header from a query printed the same way, and the
    initiator reads the names of that query as written too.
    So does the initiator for the printed `GLOBAL IN` subquery of a filter pushed down to the shards.
    """
    node1 = started_cluster.instances["node1"]
    node2 = started_cluster.instances["node2"]
    on = {"enable_table_namespaces": 1}

    test_ref = f"test_ns_plan_{uuid.uuid4().hex[:8]}"
    X = f"ns_{test_ref}"
    T = "plan_table"
    T2 = "plan_table_without_overlap"
    D = f"dist_{test_ref}"
    D2 = f"dist2_{test_ref}"
    S = f"set_{test_ref}"
    L = f"local_{test_ref}"
    M = f"merge_{test_ref}"
    DM = f"dist_merge_{test_ref}"
    worker = "worker_default_database_demo"

    catalog = load_catalog_impl(started_cluster)

    # database `demo` gets tables `X.T` (5 rows) and `demo.X.T` (3 rows)
    catalog.create_namespace(X)
    create_table(catalog, X, T).append(pa.Table.from_pylist([generate_record() for _ in range(5)]))
    nested = f"{CATALOG_NAME}.{X}"
    catalog.create_namespace(nested)
    create_table(catalog, nested, T).append(pa.Table.from_pylist([generate_record() for _ in range(3)]))
    create_table(catalog, X, T2).append(pa.Table.from_pylist([generate_record() for _ in range(5)]))

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)
    create_clickhouse_iceberg_database(started_cluster, node2, CATALOG_NAME)

    try:
        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM `{X}.{T}`", settings=on))
        assert result == 5, f"table X.T: expected 5 rows, got {result}"
        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM `{nested}.{T}`", settings=on))
        assert result == 3, f"table demo.X.T: expected 3 rows, got {result}"

        # the shard's `default_database` is the catalog, so the plan names the table as `demo`.`X.T`
        node1.query(
            f"CREATE TABLE default.{D} (symbol Nullable(String)) "
            f"ENGINE = Distributed(cluster_demo_default_database, '', '{X}.{T}')"
        )
        query = f"SELECT count() FROM default.{D}"
        for serialize in (0, 1):
            result = int(node1.query(query, settings={**on, "serialize_query_plan": serialize}))
            assert result == 5, f"serialize_query_plan = {serialize}: expected 5 rows, got {result}"

        # a table-backed set `default.S`, while the catalog has a table `default.S` too
        try:
            catalog.create_namespace("default")
        except NamespaceAlreadyExistsError:
            pass
        create_table(catalog, "default", S).append(pa.Table.from_pylist([generate_record()]))
        for node in (node1, node2):
            node.query(f"CREATE TABLE default.{S} (x String) ENGINE = Set")
            node.query(f"INSERT INTO default.{S} VALUES ('kek')")

        # the catalog is the worker user's default database; the user is kept for the connections pooled on `node1`
        node2.query(f"CREATE USER IF NOT EXISTS {worker} IDENTIFIED WITH no_password DEFAULT DATABASE {CATALOG_NAME}")
        for table in (f"{CATALOG_NAME}.`{X}.{T2}`", f"default.{S}", f"{CATALOG_NAME}.`default.{S}`"):
            node2.query(f"GRANT SELECT ON {table} TO {worker}")
        node1.query(
            f"CREATE TABLE default.{D2} (symbol Nullable(String)) "
            f"ENGINE = Distributed(cluster_worker_default_database_demo, {CATALOG_NAME}, '{X}.{T2}')"
        )
        # only the serialized plan: the query text is still read under the two-part rule
        result = int(
            node1.query(
                f"SELECT count() FROM default.{D2} WHERE symbol IN default.{S}",
                settings={**on, "serialize_query_plan": 1},
            )
        )
        assert result == 5, f"set through a serialized plan: expected 5 rows, got {result}"

        # a `Merge` table `default.M` (2 rows), while the catalog has a table `default.M` (1 row) too
        create_table(catalog, "default", M).append(pa.Table.from_pylist([generate_record()]))
        # the initiator plans the shard query, so the table exists there too, empty
        for node in (node1, node2):
            node.query(f"CREATE TABLE default.{L} (symbol Nullable(String)) ENGINE = MergeTree ORDER BY tuple()")
            node.query(f"CREATE TABLE default.{M} (symbol Nullable(String)) ENGINE = Merge(default, '^{L}$')")
        node2.query(f"INSERT INTO default.{L} VALUES ('a'), ('b')")
        for table in (f"default.{M}", f"default.{L}", f"{CATALOG_NAME}.`default.{M}`"):
            node2.query(f"GRANT SELECT ON {table} TO {worker}")
        node1.query(
            f"CREATE TABLE default.{DM} (symbol Nullable(String)) "
            f"ENGINE = Distributed(cluster_worker_default_database_demo, default, {M})"
        )
        # a `Merge` table is read through a synthesized `SELECT`, which reads `default`.`M` as written too
        result = int(node1.query(f"SELECT count() FROM default.{DM}", settings={**on, "serialize_query_plan": 1}))
        assert result == 2, f"`Merge` table through a serialized plan: expected 2 rows, got {result}"

        # a cluster table function analyzes the printed query, which names the table as `demo`.`X.T`, for its header
        result = int(
            node1.query(
                f"USE {CATALOG_NAME}; SELECT count() FROM "
                f"urlCluster('cluster_simple', 'http://node1:8123/?query=SELECT+5', 'TSV', 'x UInt64') "
                f"WHERE x IN (SELECT count() FROM `{X}.{T}`)",
                settings=on,
            )
        )
        assert result == 1, f"cluster table function with a subquery over X.T (5 rows): expected 1, got {result}"

        # the temporary table of a `GLOBAL IN` set sent with a pushed-down filter takes its structure from the
        # printed subquery, which names the table as `demo`.`X.T`; the set itself is built from the resolved tree,
        # so this checks only that the query does not fail
        result = int(
            node1.query(
                f"USE {CATALOG_NAME}; SELECT count() FROM (SELECT number FROM remote('node2', numbers(10))) "
                f"WHERE number GLOBAL IN (SELECT count() FROM `{X}.{T}`)",
                settings=on,
            )
        )
        assert result == 1, f"`GLOBAL IN` subquery over X.T (5 rows) with a pushed-down filter: expected 1, got {result}"
    finally:
        node1.query(f"DROP TABLE IF EXISTS default.{D}")
        node1.query(f"DROP TABLE IF EXISTS default.{D2}")
        node1.query(f"DROP TABLE IF EXISTS default.{DM}")
        for node in (node1, node2):
            node.query(f"DROP TABLE IF EXISTS default.{S}")
            node.query(f"DROP TABLE IF EXISTS default.{M}")
            node.query(f"DROP TABLE IF EXISTS default.{L}")
        node1.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{S}`")
        node1.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{M}`")


def test_namespace_merge_and_distributed_read_children_as_written(started_cluster):
    """
    A `Merge` child and the local shard of a `Distributed` table are read through generated SQL
    which names the table as `db`.`table`; the name is read as written, not also as table
    `db.table` of the current database. The table of the `loop` table function is read the same way
    on every pass. The input query of an `Executable` table is read as written too, while that of
    the `executable` table function is a part of the calling query.
    An `INSERT ... SELECT` between `Distributed` tables runs a rewritten query on the local replica,
    and the tables of that query are read as written too.
    A `Buffer` table over a `Distributed` table analyzes the printed query again for the rows
    it holds, and the tables of that query are read as written too.
    A stored table or view is read as written even in a database named `_table_function`, and so is
    a table created by `CREATE TABLE ... AS f(...)`, while `executable` inside a stored view is a part
    of the calling query.
    """
    node1 = started_cluster.instances["node1"]
    # the tables exist on `node1` only: its replica of the shard is read in the same server
    on = {"enable_table_namespaces": 1, "prefer_localhost_replica": 1}

    test_ref = f"test_ns_children_{uuid.uuid4().hex[:8]}"
    L = f"local_{test_ref}"
    L2 = f"local2_{test_ref}"
    D = f"dist_{test_ref}"
    D2 = f"dist2_{test_ref}"
    OUT = f"out_{test_ref}"
    DOUT = f"dist_out_{test_ref}"
    E = f"exec_{test_ref}"
    B = f"buf_{test_ref}"
    F = f"f_{test_ref}"
    TF_E = f"tf_exec_{test_ref}"
    TF_V = f"tf_view_{test_ref}"
    EC = f"exec_copy_{test_ref}"
    VC = f"view_copy_{test_ref}"
    VN = f"view_none_{test_ref}"
    CO = f"catalog_only_{test_ref}"
    VX = f"view_exec_{test_ref}"
    user = f"u_dist_{test_ref}"
    script = f"{test_ref}.sh"
    scripts_path = node1.query(
        "SELECT value FROM system.server_settings WHERE name = 'user_scripts_path'"
    ).strip()

    catalog = load_catalog_impl(started_cluster)

    # a table `default.L` (1 row), while the catalog has a table `default.L` (5 rows) too
    try:
        catalog.create_namespace("default")
    except NamespaceAlreadyExistsError:
        pass
    create_table(catalog, "default", L).append(pa.Table.from_pylist([generate_record() for _ in range(5)]))
    # a table `default.CO` in the catalog only
    create_table(catalog, "default", CO)

    create_clickhouse_iceberg_database(started_cluster, node1, CATALOG_NAME)

    try:
        node1.query(f"CREATE TABLE default.{L} (symbol Nullable(String)) ENGINE = Memory")
        node1.query(f"INSERT INTO default.{L} VALUES ('a')")
        # no table `default.L2` in the catalog
        node1.query(f"CREATE TABLE default.{L2} (symbol Nullable(String)) ENGINE = Memory")
        node1.query(f"INSERT INTO default.{L2} VALUES ('a'), ('b')")
        # `node1` is a replica of the only shard of `cluster_simple`, so the shard is read locally
        for dist, local in ((D, L), (D2, L2)):
            node1.query(
                f"CREATE TABLE default.{dist} (symbol Nullable(String)) "
                f"ENGINE = Distributed(cluster_simple, default, {local})"
            )

        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM `default.{L}`", settings=on))
        assert result == 5, f"catalog table default.L: expected 5 rows, got {result}"
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{L}", settings=on
        )
        assert "AMBIGUOUS_IDENTIFIER" in err, f"direct read of default.L: {err}"

        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{D}", settings=on))
        assert result == 1, f"`Distributed` table: expected 1 row, got {result}"

        result = int(
            node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM merge('default', '^({L}|{D2})$')", settings=on)
        )
        assert result == 3, f"`Merge` over the table and a `Distributed` table: expected 3 rows, got {result}"

        result = int(
            node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM merge('default', '^({L}|{D})$')", settings=on)
        )
        assert result == 2, f"`Merge` over the table and a `Distributed` table over it: expected 2 rows, got {result}"

        # `loop` names its table in a query generated on every pass
        for loop_argument in (f"'default', '{L}'", f"default.{L}"):
            result = node1.query(
                f"USE {CATALOG_NAME}; SELECT symbol FROM loop({loop_argument}) LIMIT 1", settings=on
            ).strip()
            assert result == "a", f"`loop({loop_argument})` must read the database table: {result}"
        result = node1.query(
            f"USE {CATALOG_NAME}; SELECT symbol FROM loop('{CATALOG_NAME}', 'default.{L}') LIMIT 1", settings=on
        ).strip()
        assert result == "kek", f"`loop` over the catalog table: {result}"

        # the user can read the catalog table but not `default.L`
        node1.query(f"DROP USER IF EXISTS {user}")
        node1.query(f"CREATE USER {user} IDENTIFIED WITH no_password")
        node1.query(f"GRANT SELECT ON default.{D} TO {user}")
        node1.query(f"GRANT SELECT ON {CATALOG_NAME}.`default.{L}` TO {user}")
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{D}", settings=on, user=user
        )
        assert "ACCESS_DENIED" in err, f"`Distributed` table must read the database table: {err}"

        # `INSERT ... SELECT` between `Distributed` tables runs a rewritten query on the local replica of the shard:
        # it reads `default.L`, the table of the source, not the catalog table `default.L`
        node1.query(f"CREATE TABLE default.{OUT} (symbol Nullable(String)) ENGINE = Memory")
        node1.query(
            f"CREATE TABLE default.{DOUT} (symbol Nullable(String)) "
            f"ENGINE = Distributed(cluster_simple, default, {OUT})"
        )
        insert_select = f"USE {CATALOG_NAME}; INSERT INTO default.{DOUT} SELECT symbol FROM default.{D}"
        node1.query(insert_select, settings=on)
        result = int(node1.query(f"SELECT count() FROM default.{OUT}"))
        assert result == 1, f"`INSERT ... SELECT` between `Distributed` tables: expected 1 row, got {result}"

        # the user can read the catalog table but not `default.L`
        node1.query(f"GRANT INSERT ON default.{DOUT} TO {user}")
        node1.query(f"GRANT INSERT ON default.{OUT} TO {user}")
        _, err = node1.query_and_get_answer_with_error(insert_select, settings=on, user=user)
        assert "ACCESS_DENIED" in err, f"`INSERT ... SELECT` must read the database table: {err}"
        result = int(node1.query(f"SELECT count() FROM default.{OUT}"))
        assert result == 1, f"nothing is inserted without a grant on the table: expected 1 row, got {result}"

        # a table in a subquery of the rewritten query is read as written too: `default.L2` has no table
        # of that name in the catalog, so only the name in the subquery has two readings
        node1.query(
            f"USE {CATALOG_NAME}; INSERT INTO default.{DOUT} SELECT symbol FROM default.{D2} "
            f"WHERE symbol IN (SELECT symbol FROM default.{L})",
            settings=on,
        )
        result = int(node1.query(f"SELECT count() FROM default.{OUT}"))
        assert result == 2, f"`INSERT ... SELECT` with a subquery: expected 2 rows, got {result}"

        # a script that copies its input to its output
        script_file = f"{scripts_path}/{script}"
        node1.exec_in_container(
            ["bash", "-c", f"mkdir -p {scripts_path} && printf '#!/bin/bash\\ncat\\n' > {script_file} && chmod +x {script_file}"],
            user="root",
        )
        executable_on = {**on, "allow_executable_tables": 1}
        node1.query(
            f"CREATE TABLE default.{E} (symbol Nullable(String)) "
            f"ENGINE = Executable('{script}', 'TSV', (SELECT symbol FROM default.{L}))"
        )
        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{E}", settings=executable_on))
        assert result == 1, f"`Executable` table: expected 1 row, got {result}"
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM "
            f"executable('{script}', 'TSV', 'symbol Nullable(String)', (SELECT symbol FROM default.{L}))",
            settings=executable_on,
        )
        assert "AMBIGUOUS_IDENTIFIER" in err, f"`executable` table function: {err}"

        node1.query(f"GRANT SELECT ON default.{E} TO {user}")
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{E}", settings=executable_on, user=user
        )
        assert "ACCESS_DENIED" in err, f"`Executable` table must read the database table: {err}"

        # a user database named `_table_function` holds stored definitions, not table function queries
        node1.query("CREATE DATABASE IF NOT EXISTS _table_function ENGINE = Memory")
        node1.query(
            f"CREATE TABLE _table_function.{TF_E} (symbol Nullable(String)) "
            f"ENGINE = Executable('{script}', 'TSV', (SELECT symbol FROM default.{L}))"
        )
        result = int(
            node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM _table_function.{TF_E}", settings=executable_on)
        )
        assert result == 1, f"`Executable` table in `_table_function`: expected 1 row, got {result}"

        node1.query(f"GRANT SELECT ON _table_function.{TF_E} TO {user}")
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM _table_function.{TF_E}", settings=executable_on, user=user
        )
        assert "ACCESS_DENIED" in err, f"`Executable` table in `_table_function` must read the database table: {err}"

        node1.query(f"CREATE VIEW _table_function.{TF_V} AS SELECT symbol FROM default.{L}")
        result = int(
            node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM _table_function.{TF_V}", settings=executable_on)
        )
        assert result == 1, f"view in `_table_function`: expected 1 row, got {result}"

        # tables created from a table function are stored definitions
        node1.query(
            f"CREATE TABLE default.{EC} AS "
            f"executable('{script}', 'TSV', 'symbol Nullable(String)', (SELECT symbol FROM default.{L}))"
        )
        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{EC}", settings=executable_on))
        assert result == 1, f"table created from `executable`: expected 1 row, got {result}"

        # the structure is inferred from the query as written too
        node1.query(
            f"USE {CATALOG_NAME}; CREATE TABLE default.{VC} AS view(SELECT symbol FROM default.{L})", settings=on
        )
        result = int(node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{VC}", settings=on))
        assert result == 1, f"table created from `view`: expected 1 row, got {result}"
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; CREATE TABLE default.{VN} AS view(SELECT symbol FROM default.{CO})", settings=on
        )
        assert "UNKNOWN_TABLE" in err, f"table created from `view` over a table of the catalog only: {err}"

        # the query of `executable` keeps the current-database reading inside a stored view
        node1.query(
            f"CREATE VIEW default.{VX} AS SELECT * FROM "
            f"executable('{script}', 'TSV', 'symbol Nullable(String)', (SELECT symbol FROM default.{L}))"
        )
        _, err = node1.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; SELECT count() FROM default.{VX}", settings=executable_on
        )
        assert "AMBIGUOUS_IDENTIFIER" in err, f"view over `executable`: {err}"

        # a `Buffer` over the `Distributed` table analyzes the printed query once more for the rows in its buffers
        node1.query(
            f"CREATE TABLE default.{B} (symbol Nullable(String)) "
            f"ENGINE = Buffer(default, {D}, 1, 3600, 3600, 1000000, 10000000, 1000000000, 10000000000)"
        )
        # the body of a SQL function is read as written, and its tables stay the same in the printed query
        node1.query(f"CREATE FUNCTION {F} AS x -> x IN (SELECT symbol FROM default.{L})")
        result = int(
            node1.query(f"USE {CATALOG_NAME}; SELECT count() FROM default.{B} WHERE {F}(symbol)", settings=on)
        )
        assert result == 1, f"`Buffer` table with a SQL function: expected 1 row, got {result}"
    finally:
        node1.query(f"DROP USER IF EXISTS {user}")
        node1.query(f"DROP FUNCTION IF EXISTS {F}")
        node1.query("DROP DATABASE IF EXISTS _table_function")
        for table in (B, DOUT, OUT, D, D2, E, VX, VC, VN, EC, L, L2):
            node1.query(f"DROP TABLE IF EXISTS default.{table}")
        node1.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{L}`")
        node1.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{CO}`")
        node1.exec_in_container(["rm", "-f", f"{scripts_path}/{script}"], user="root")


def test_namespace_time_series_reads_targets_as_written(started_cluster):
    """
    A `TimeSeries` table reads its target tables through generated SQL which names them as
    `db`.`table`; these names are read as written, not also as table `db.table` of the current
    database. A two-part name written by the user is still read under the two-part rule.
    """
    node = started_cluster.instances["node1"]
    on = {"enable_table_namespaces": 1}
    allow_time_series = {"allow_experimental_time_series_table": 1}

    test_ref = f"test_ns_ts_{uuid.uuid4().hex[:8]}"
    SAMPLES = f"samples_{test_ref}"
    TAGS = f"tags_{test_ref}"
    FAMILIES = f"families_{test_ref}"
    TS = f"ts_{test_ref}"
    TS_INNER = f"ts_inner_{test_ref}"
    targets = (SAMPLES, TAGS, FAMILIES)

    catalog = load_catalog_impl(started_cluster)

    # the catalog has tables `default.SAMPLES`, `default.TAGS`, `default.FAMILIES` of another structure
    try:
        catalog.create_namespace("default")
    except NamespaceAlreadyExistsError:
        pass
    for target in targets:
        create_table(catalog, "default", target).append(pa.Table.from_pylist([generate_record()]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    try:
        node.query(
            f"CREATE TABLE default.{SAMPLES} (id UUID, timestamp DateTime64(3), value Float64) "
            f"ENGINE = MergeTree ORDER BY (id, timestamp)"
        )
        node.query(
            f"CREATE TABLE default.{TAGS} "
            f"(id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) "
            f"ENGINE = ReplacingMergeTree ORDER BY (metric_name, id)"
        )
        node.query(
            f"CREATE TABLE default.{FAMILIES} "
            f"(metric_family String, type LowCardinality(String), unit LowCardinality(String), help String) "
            f"ENGINE = ReplacingMergeTree ORDER BY metric_family"
        )
        # external targets need version 9 or earlier; without the recent samples table all samples are in `SAMPLES`
        node.query(
            f"CREATE TABLE default.{TS} ENGINE = TimeSeries SETTINGS version = 8, recent_samples_ttl_seconds = 0 "
            f"SAMPLES default.{SAMPLES} TAGS default.{TAGS} METRIC FAMILIES default.{FAMILIES}",
            settings=allow_time_series,
        )
        node.query(f"CREATE TABLE default.{TS_INNER} ENGINE = TimeSeries", settings=allow_time_series)
        for table in (TS, TS_INNER):
            node.query(
                f"INSERT INTO default.{table} (metric_name, tags, samples, metric_family, type, unit, help) VALUES "
                f"('up', {{'job': 'kek'}}, [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)], "
                f"'up', 'gauge', '', 'is it up')"
            )

        reads = {
            # external targets, each one has a catalog table of the same dotted name
            f"SELECT arrayMap(s -> s.2, samples) FROM default.{TS}": "[1,2]",
            f"SELECT metric_name, tags['job'] FROM default.{TS}": "up\tkek",
            f"SELECT metric_family, type, help FROM default.{TS}": "up\tgauge\tis it up",
            f"SELECT value FROM timeSeriesSelector(default.{TS}, 'up', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') "
            f"ORDER BY timestamp": "1\n2",
            # inner targets `default`.`.inner_id.<kind>.<uuid>`
            f"SELECT count() FROM (SELECT metric_name FROM default.{TS_INNER})": "1",
        }
        for settings in ({}, on):
            for query, expected in reads.items():
                result = node.query(f"USE {CATALOG_NAME}; {query}", settings=settings).strip()
                assert result == expected, f"{query}, settings {settings}: expected {expected!r}, got {result!r}"

        # a name written by the user is still ambiguous
        for target in targets:
            _, err = node.query_and_get_answer_with_error(
                f"USE {CATALOG_NAME}; SELECT count() FROM default.{target}", settings=on
            )
            assert "AMBIGUOUS_IDENTIFIER" in err, f"direct read of default.{target}: {err}"
    finally:
        for table in (TS, TS_INNER, *targets):
            node.query(f"DROP TABLE IF EXISTS default.{table}")
        for target in targets:
            node.query(f"DROP TABLE IF EXISTS {CATALOG_NAME}.`default.{target}`")


def test_three_part_identifier(started_cluster):
    """
    Test 3-part compound identifier syntax: db.namespace.table
    """
    node = started_cluster.instances["node1"]
    ns_settings = {"enable_table_namespaces": 1}

    test_ref = f"test_three_part_identifier_{uuid.uuid4().hex[:8]}"
    table_name = f"{test_ref}_table"
    namespace = f"{test_ref}_ns"  # Single-level namespace

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    table = create_table(catalog, namespace, table_name)

    num_rows = 5
    data = [generate_record() for _ in range(num_rows)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    # This should work the same as demo.`namespace.table`
    count_3part = int(
        node.query(f"SELECT count() FROM {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings)
    )
    assert count_3part == num_rows, f"Expected {num_rows} rows, got {count_3part}"

    # compare with backtick syntax - should give same result
    count_backtick = int(node.query(f"SELECT count() FROM {CATALOG_NAME}.`{namespace}.{table_name}`"))
    assert count_3part == count_backtick, "3-part and backtick syntax should return same results"

    # EXISTS TABLE with 3-part identifier
    exists_result = node.query(
        f"EXISTS TABLE {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings
    ).strip()
    assert exists_result == "1", f"EXISTS TABLE should return 1, got {exists_result}"

    # DESCRIBE with 3-part identifier
    desc_3part = node.query(f"DESCRIBE {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings)
    desc_backtick = node.query(f"DESCRIBE {CATALOG_NAME}.`{namespace}.{table_name}`")
    assert desc_3part == desc_backtick, "DESCRIBE output should match between syntaxes"

    # SHOW CREATE TABLE with 3-part identifier
    show_create_3part = node.query(
        f"SHOW CREATE TABLE {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings
    )
    show_create_backtick = node.query(f"SHOW CREATE TABLE {CATALOG_NAME}.`{namespace}.{table_name}`")
    assert show_create_3part == show_create_backtick, "SHOW CREATE TABLE output should match between syntaxes"

    # SHOW COLUMNS with 3-part identifier
    cols = node.query(f"SHOW COLUMNS FROM {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings)
    assert "symbol" in cols and "bid" in cols, f"dotted SHOW COLUMNS failed: {cols}"

    # non-existent table with 3-part identifier
    try:
        node.query(f"SELECT * FROM {CATALOG_NAME}.{namespace}.nonexistent_table", settings=ns_settings)
        assert False, "Should have raised exception for non-existent table"
    except Exception as e:
        assert "doesn't exist" in str(e) or "UNKNOWN_TABLE" in str(e)

    # without the setting, the multipart path is rejected, while the quoted name works
    error = node.query_and_get_error(f"SELECT count() FROM {CATALOG_NAME}.{namespace}.{table_name}")
    assert "INVALID_IDENTIFIER" in error, f"multipart path should be disabled: {error}"
    multipart = node.query(f"SELECT count() FROM {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings)
    quoted = node.query(f"SELECT count() FROM {CATALOG_NAME}.`{namespace}.{table_name}`")
    assert multipart == quoted, f"multipart path and quoted name differ: {multipart} vs {quoted}"


def test_multi_level_namespace(started_cluster):
    """
    Test N-part compound identifier syntax with multiple namespace levels: db.ns1.ns2.table
    """
    node = started_cluster.instances["node1"]
    ns_settings = {"enable_table_namespaces": 1}

    test_ref = f"test_multi_ns_{uuid.uuid4().hex[:8]}"
    table_name = f"{test_ref}_table"
    ns_level1 = f"{test_ref}_l1"
    ns_level2 = f"{test_ref}_l2"
    multi_namespace = f"{ns_level1}.{ns_level2}"  # Two-level namespace

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(multi_namespace)

    table = create_table(catalog, multi_namespace, table_name)

    num_rows = 5
    data = [generate_record() for _ in range(num_rows)]
    df = pa.Table.from_pylist(data)
    table.append(df)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    # 4-part identifier SELECT (db.ns1.ns2.table)
    count_4part = int(
        node.query(
            f"SELECT count() FROM {CATALOG_NAME}.{ns_level1}.{ns_level2}.{table_name}",
            settings=ns_settings,
        )
    )
    assert count_4part == num_rows, f"Expected {num_rows} rows, got {count_4part}"

    # compare with backtick syntax - should give same result
    count_backtick = int(node.query(f"SELECT count() FROM {CATALOG_NAME}.`{multi_namespace}.{table_name}`"))
    assert count_4part == count_backtick, "4-part and backtick syntax should return same results"

    # EXISTS TABLE with 4-part identifier
    exists_result = node.query(
        f"EXISTS TABLE {CATALOG_NAME}.{ns_level1}.{ns_level2}.{table_name}", settings=ns_settings
    ).strip()
    assert exists_result == "1", f"EXISTS TABLE should return 1, got {exists_result}"

    # non-existent table with 4-part identifier
    try:
        node.query(
            f"SELECT * FROM {CATALOG_NAME}.{ns_level1}.{ns_level2}.nonexistent_table",
            settings=ns_settings,
        )
        assert False, "Should have raised exception for non-existent table"
    except Exception as e:
        assert "doesn't exist" in str(e) or "UNKNOWN_TABLE" in str(e)


def test_namespace_path_ddl(started_cluster):
    """
    CREATE and DROP over an explicit multipart path address the namespace; a
    two-part CREATE still reads as a database name.
    """
    node = started_cluster.instances["node1"]
    ns_settings = {"enable_table_namespaces": 1}

    test_ref = f"test_ns_createdrop_{uuid.uuid4().hex[:8]}"
    namespace = f"ns_{test_ref}"
    table_name = "create_drop_table"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    full_name = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    try:
        # CREATE and DROP through an explicit path
        node.query(
            f"CREATE TABLE {CATALOG_NAME}.{namespace}.{table_name} (x String) "
            f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{test_ref}/', '{minio_access_key}', '{minio_secret_key}')",
            settings={
                "enable_table_namespaces": 1,
                "write_full_path_in_iceberg_metadata": 1,
            },
        )
        assert node.query(f"EXISTS TABLE {full_name}").strip() == "1"

        node.query(f"DROP TABLE {CATALOG_NAME}.{namespace}.{table_name}", settings=ns_settings)
        assert node.query(f"EXISTS TABLE {full_name}").strip() == "0"

        # A two-part CREATE keeps the database reading: no database `X` means
        # `UNKNOWN_DATABASE`, the catalog namespace is never consulted.
        _, err = node.query_and_get_answer_with_error(
            f"USE {CATALOG_NAME}; CREATE TABLE {namespace}.{table_name} (x String) ENGINE = Memory",
            settings=ns_settings,
        )
        assert "UNKNOWN_DATABASE" in err, f"two-part CREATE must be rejected: {err}"
    finally:
        node.query(f"DROP TABLE IF EXISTS {full_name}")


def test_namespace_nested_sql_ddl(started_cluster):
    """
    CREATE and DROP through SQL in a nested namespace must address the namespace
    as components in REST requests, not as one dotted string.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_ns_nested_ddl_{uuid.uuid4().hex[:8]}"
    root = f"ns_{test_ref}"
    table_name = "nested_ddl_table"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(root)
    catalog.create_namespace(f"{root}.sub")

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    node.query(
        f"CREATE TABLE {CATALOG_NAME}.{root}.sub.{table_name} (x String) "
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{test_ref}/{table_name}/', 'minio', '{minio_secret_key}')",
        settings={
            "enable_table_namespaces": 1,
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    assert (
        int(node.query(f"EXISTS TABLE {CATALOG_NAME}.`{root}.sub.{table_name}`").strip()) == 1
    ), "table must exist in the nested namespace"

    node.query(
        f"DROP TABLE {CATALOG_NAME}.{root}.sub.{table_name}",
        settings={"enable_table_namespaces": 1},
    )
    assert (
        int(node.query(f"EXISTS TABLE {CATALOG_NAME}.`{root}.sub.{table_name}`").strip()) == 0
    ), "table must be dropped from the nested namespace"

    # a name without a namespace is an existence probe, not an error
    assert (
        int(node.query(f"EXISTS TABLE {CATALOG_NAME}.name_without_namespace").strip()) == 0
    ), "EXISTS on a non-namespaced name must return 0"

    # IF NOT EXISTS must not turn an invalid (non-namespaced) name into a silent no-op
    _, err = node.query_and_get_answer_with_error(
        f"CREATE TABLE IF NOT EXISTS {CATALOG_NAME}.{table_name}_without_namespace (x String) "
        f"ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{test_ref}/{table_name}_without_namespace/', 'minio', '{minio_secret_key}')",
        settings={
            "enable_table_namespaces": 1,
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )
    assert "BAD_ARGUMENTS" in err, f"CREATE IF NOT EXISTS of a non-namespaced name must fail: {err}"
    assert (
        int(node.query(f"EXISTS TABLE {CATALOG_NAME}.{table_name}_without_namespace").strip()) == 0
    ), "no table may appear for a non-namespaced name"


def test_namespace_path_reads_and_gating(started_cluster):
    """
    Inserts by a multipart path, multipart column qualifiers and nested paths
    with a quoted dotted component resolve with the setting on; the multipart
    column qualifier is gated.
    """
    node = started_cluster.instances["node1"]
    ns_settings = {"enable_table_namespaces": 1}
    insert_settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
        **ns_settings,
    }

    test_ref = f"test_ns_path_reads_{uuid.uuid4().hex[:8]}"
    ns = f"ns_{test_ref}"
    row = "(NULL, 'AAPL', 193.24, 193.31, tuple('bot'))"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(ns)
    catalog.create_namespace(f"{ns}.child")
    table = create_table(catalog, ns, "t")
    table.append(pa.Table.from_pylist([generate_record() for _ in range(3)]))
    table_child = create_table(catalog, f"{ns}.child", "t2")
    table_child.append(pa.Table.from_pylist([generate_record() for _ in range(2)]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    node.query(f"INSERT INTO {CATALOG_NAME}.{ns}.t VALUES {row}", settings=insert_settings)
    result = node.query(
        f"SELECT count() FROM {CATALOG_NAME}.`{ns}.t`", settings=ns_settings
    ).strip()
    assert result == "4", f"INSERT by three-part path: {result}"

    for query in (
        f"SELECT {CATALOG_NAME}.{ns}.t.symbol FROM {CATALOG_NAME}.{ns}.t WHERE symbol = 'kek' LIMIT 1",
        f"SELECT {ns}.t.symbol FROM {CATALOG_NAME}.{ns}.t WHERE symbol = 'kek' LIMIT 1",
        f"SELECT a.symbol FROM {CATALOG_NAME}.{ns}.t AS a WHERE symbol = 'kek' LIMIT 1",
    ):
        result = node.query(query, settings=ns_settings).strip()
        assert result == "kek", f"qualified column in `{query}`: {result}"

    gated_query = f"SELECT max({ns}.t.bid) FROM {CATALOG_NAME}.`{ns}.t`"
    result = node.query(gated_query, settings=ns_settings).strip()
    assert result != "", "multipart column qualifier must work with the setting on"
    _, err = node.query_and_get_answer_with_error(gated_query)
    assert (
        "UNKNOWN_IDENTIFIER" in err
        or "Unknown expression" in err
        or "INVALID_IDENTIFIER" in err
    ), f"multipart column qualifier must fail with the setting off: {err}"

    quoted_component = node.query(
        f"SELECT count() FROM {CATALOG_NAME}.`{ns}.child`.t2", settings=ns_settings
    )
    multipart = node.query(
        f"SELECT count() FROM {CATALOG_NAME}.{ns}.child.t2", settings=ns_settings
    )
    assert (
        quoted_component == multipart
    ), f"quoted dotted component and multipart path differ: {quoted_component} vs {multipart}"


def test_namespace_postgresql_wire(started_cluster):
    """
    A PostgreSQL wire session of a user whose settings enable the setting can
    query a three-part path.
    """
    node = started_cluster.instances["node1"]

    test_ref = f"test_ns_postgresql_{uuid.uuid4().hex[:8]}"
    ns = f"ns_{test_ref}"
    user = f"pg_{test_ref}"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(ns)
    table = create_table(catalog, ns, "t")
    table.append(pa.Table.from_pylist([generate_record() for _ in range(3)]))

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    conn = None
    try:
        node.query(
            f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS enable_table_namespaces = 1"
        )
        node.query(f"GRANT SELECT ON {CATALOG_NAME}.* TO {user}")

        conn = psycopg2.connect(
            host=node.ip_address,
            port=POSTGRESQL_PORT,
            user=user,
            password="",
            dbname=CATALOG_NAME,
        )
        cur = conn.cursor()
        cur.execute(f"SELECT count() FROM {CATALOG_NAME}.{ns}.t")
        result = cur.fetchone()[0]
        assert int(result) == 3, f"three-part path over the PostgreSQL wire: expected 3 rows, got {result!r}"
        cur.close()
    finally:
        if conn is not None:
            conn.close()
        node.query(f"DROP USER IF EXISTS {user}")


def test_alter_database_settings_not_supported(started_cluster):
    node = started_cluster.instances["node1"]

    db_name = f"iceberg_alter_settings_{uuid.uuid4().hex}"
    create_clickhouse_iceberg_database(started_cluster, node, db_name)

    fake_token = f"fake_secret_token_{uuid.uuid4().hex}"

    qid_alter = uuid.uuid4().hex
    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING warehouse = 'other_warehouse'"
    )
    assert "BAD_ARGUMENTS" in error
    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_bearer_token = '{fake_token}'",
        query_id=qid_alter,
    )
    assert "BAD_ARGUMENTS" in error

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING no_such_setting = 1"
    )
    assert "BAD_ARGUMENTS" in error or "UNKNOWN_SETTING" in error

    show_result = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert "other_warehouse" not in show_result
    assert "onelake_bearer_token" not in show_result
    node.query(
        f"SELECT name FROM system.tables WHERE database = '{db_name}' SETTINGS show_data_lake_catalogs_in_system_tables = true"
    )

    node.query("SYSTEM FLUSH LOGS system.query_log")
    logged_query = node.query(
        f"SELECT arrayStringConcat(groupArray(query), '\\n') FROM system.query_log WHERE query_id = '{qid_alter}'"
    )
    assert fake_token not in logged_query
    assert "[HIDDEN]" in logged_query

    node.query(f"DROP DATABASE {db_name}")

    glue_db_name = f"glue_alter_settings_{uuid.uuid4().hex}"
    node.query(
        f"""
        ATTACH DATABASE {glue_db_name} ENGINE = DataLakeCatalog('http://fake-glue:1')
        SETTINGS catalog_type = 'glue', region = 'us-east-1', storage_endpoint = 'http://fake-glue:1/x'
        """,
        settings={"allow_database_glue_catalog": 1},
    )
    error = node.query_and_get_error(
        f"ALTER DATABASE {glue_db_name} MODIFY SETTING region = 'eu-west-1'"
    )
    assert "NOT_IMPLEMENTED" in error
    node.query(f"DROP DATABASE {glue_db_name}")


def test_alter_database_settings_rest_auth_header(started_cluster):
    node = started_cluster.instances["node1"]

    db_name = f"rest_alter_auth_header_{uuid.uuid4().hex}"
    old_header = f"Authorization: Bearer old_{uuid.uuid4().hex}"
    new_header = f"Authorization: Bearer new_{uuid.uuid4().hex}"

    node.query(
        f"""
        ATTACH DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-rest:1/api')
        SETTINGS catalog_type = 'rest', warehouse = 'wh', auth_header = '{old_header}'
        """,
        settings={"allow_database_iceberg": 1},
    )

    node.query(
        f"ALTER DATABASE {db_name} MODIFY SETTING auth_header = '{new_header}'"
    )

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING catalog_credential = 'id:secret'"
    )
    assert "BAD_ARGUMENTS" in error

    show_result = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert new_header not in show_result
    assert "[HIDDEN]" in show_result

    node.restart_clickhouse()

    engine_full_with_secrets = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'",
        settings={"format_display_secrets_in_show_and_select": 1},
    )
    assert new_header in engine_full_with_secrets
    assert old_header not in engine_full_with_secrets

    node.query(f"DROP DATABASE {db_name}")


def test_alter_database_settings_onelake_persistence(started_cluster):
    node = started_cluster.instances["node1"]

    db_name = f"onelake_alter_persist_{uuid.uuid4().hex}"
    old_token = f"secret_token_{uuid.uuid4().hex}"
    new_token = f"secret_token_{uuid.uuid4().hex}"

    node.query(
        f"""
        ATTACH DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-onelake:1/api')
        SETTINGS catalog_type = 'onelake', warehouse = 'wh', onelake_tenant_id = 'tenant-0', onelake_tenant_id = 'tenant-1', onelake_bearer_token = '{old_token}'
        """,
        settings={"allow_database_iceberg": 1},
    )

    node.query(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_tenant_id = 'tenant-2', onelake_bearer_token = '{new_token}'"
    )

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_client_id = 'client-1'"
    )
    assert "BAD_ARGUMENTS" in error

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING warehouse = 'other_warehouse'"
    )
    assert "BAD_ARGUMENTS" in error

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_bearer_token = ''"
    )
    assert "BAD_ARGUMENTS" in error

    show_result = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert "tenant-2" in show_result
    assert new_token not in show_result
    assert old_token not in show_result
    assert "[HIDDEN]" in show_result

    engine_full_with_secrets = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'",
        settings={"format_display_secrets_in_show_and_select": 1},
    )
    assert "tenant-2" in engine_full_with_secrets
    assert new_token in engine_full_with_secrets
    assert old_token not in engine_full_with_secrets

    node.restart_clickhouse()

    show_result = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert "tenant-2" in show_result
    assert "tenant-0" not in show_result
    assert "tenant-1" not in show_result
    assert new_token not in show_result
    assert "[HIDDEN]" in show_result

    engine_full = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'"
    )
    assert "tenant-2" in engine_full
    assert "tenant-0" not in engine_full
    assert "tenant-1" not in engine_full
    assert new_token not in engine_full

    engine_full_with_secrets = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'",
        settings={"format_display_secrets_in_show_and_select": 1},
    )
    assert new_token in engine_full_with_secrets
    assert old_token not in engine_full_with_secrets

    node.query(f"DROP DATABASE {db_name}")


def test_alter_database_settings_onelake_refresh_token(started_cluster):
    node = started_cluster.instances["node1"]

    db_name = f"onelake_refresh_token_{uuid.uuid4().hex}"
    old_token = f"refresh_token_{uuid.uuid4().hex}"
    new_token = f"refresh_token_{uuid.uuid4().hex}"

    error = node.query_and_get_error(
        f"""
        CREATE DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-onelake:1/api')
        SETTINGS catalog_type = 'onelake', warehouse = 'wh', onelake_tenant_id = 'tenant-1', onelake_refresh_token = '{old_token}'
        """,
        settings={"allow_database_iceberg": 1},
    )
    assert "BAD_ARGUMENTS" in error

    error = node.query_and_get_error(
        f"""
        CREATE DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-onelake:1/api')
        SETTINGS catalog_type = 'onelake', warehouse = 'wh', onelake_tenant_id = 'tenant-1', onelake_client_id = 'client-1', onelake_refresh_token = '{old_token}', oauth_server_use_request_body = 0
        """,
        settings={"allow_database_iceberg": 1},
    )
    assert "BAD_ARGUMENTS" in error
    assert "oauth_server_use_request_body" in error

    # In refresh-token mode the catalog access token is reused for Azure storage,
    # so a non-storage auth_scope is rejected at CREATE time.
    error = node.query_and_get_error(
        f"""
        CREATE DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-onelake:1/api')
        SETTINGS catalog_type = 'onelake', warehouse = 'wh', onelake_tenant_id = 'tenant-1', onelake_client_id = 'client-1', onelake_refresh_token = '{old_token}', auth_scope = 'api://my-catalog/.default'
        """,
        settings={"allow_database_iceberg": 1},
    )
    assert "BAD_ARGUMENTS" in error
    assert "auth_scope" in error

    node.query(
        f"""
        ATTACH DATABASE {db_name} ENGINE = DataLakeCatalog('http://fake-onelake:1/api')
        SETTINGS catalog_type = 'onelake', warehouse = 'wh', onelake_tenant_id = 'tenant-1', onelake_client_id = 'client-1', onelake_refresh_token = '{old_token}'
        """,
        settings={"allow_database_iceberg": 1},
    )

    node.query(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_refresh_token = '{new_token}'"
    )

    error = node.query_and_get_error(
        f"ALTER DATABASE {db_name} MODIFY SETTING onelake_bearer_token = 'token'"
    )
    assert "BAD_ARGUMENTS" in error

    show_result = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert new_token not in show_result
    assert "[HIDDEN]" in show_result

    node.restart_clickhouse()

    engine_full_with_secrets = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'",
        settings={"format_display_secrets_in_show_and_select": 1},
    )
    assert new_token in engine_full_with_secrets
    assert old_token not in engine_full_with_secrets

    engine_full = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'"
    )
    assert new_token not in engine_full

    node.query(f"DROP DATABASE {db_name}")


def test_catalog_listing_error_surfaces_in_system_tables(started_cluster):
    """
    Regression test: an error from the catalog while listing tables (e.g. expired
    catalog credentials) must not be silently turned into an empty listing when the
    user explicitly opted into showing datalake catalogs in system tables with
    show_data_lake_catalogs_in_system_tables=1. Without the opt-in the old tolerant
    behaviour is kept (system tables must not fail because of one broken catalog).
    """
    node = started_cluster.instances["node1"]

    root_namespace = f"clickhouse_{uuid.uuid4()}"
    namespace = f"{root_namespace}_test_listing_error"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    create_table(catalog, namespace, "table_x")

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)

    node.query("SYSTEM ENABLE FAILPOINT datalake_get_tables_throw")
    try:
        assert (
            node.query(
                f"SELECT count() FROM system.iceberg_files WHERE database = '{CATALOG_NAME}'"
            ).strip()
            == "0"
        )

        error = node.query_and_get_error(
            f"SELECT count() FROM system.iceberg_files WHERE database = '{CATALOG_NAME}' "
            "SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert "Injected catalog listing failure" in error

        error = node.query_and_get_error(
            f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' "
            "SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert "Injected catalog listing failure" in error

        error = node.query_and_get_error(
            f"SELECT name, engine FROM system.tables WHERE database = '{CATALOG_NAME}' "
            "SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        assert "Injected catalog listing failure" in error
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_get_tables_throw")

    result = node.query(
        f"SELECT name FROM system.tables WHERE database = '{CATALOG_NAME}' "
        "SETTINGS show_data_lake_catalogs_in_system_tables = 1"
    )
    assert "table_x" in result

    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


def test_incremental_refreshable_mv_rest_catalog(started_cluster):
    # Exactly-once incremental refreshable MV writing MergeTree -> a REST-catalog Iceberg table.
    # The refresh appends through the catalog's compare-and-swap commit and embeds the advanced cursor
    # in the append snapshot's summary, so data and cursor commit together. The MV lives in an Atomic
    # database (no Keeper coordination znode), so a restart between rounds proves the cursor was read
    # back from the catalog: round 2 appends only the new rows (exactly-once), not the whole source.
    node = started_cluster.instances["node1"]

    uid = uuid.uuid4().hex[:12]
    namespace = f"irmv_ns_{uid}"
    tgt_table = f"irmv_tgt_{uid}"
    src = f"irmv_src_{uid}"
    mv = f"irmv_mv_{uid}"
    tgt = f"{CATALOG_NAME}.`{namespace}.{tgt_table}`"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, tgt_table, "(k Int64)")

    # MergeTree source with the block-number/offset columns the streaming cursor reads.
    node.query(
        f"""
        CREATE TABLE {src} (k Int64)
        ENGINE = MergeTree ORDER BY k
        SETTINGS
            enable_block_number_column = 1,
            enable_block_offset_column = 1,
            add_minmax_index_for_block_number_column = 1,
            add_minmax_index_for_block_offset_column = 1,
            part_minmax_index_columns = 'with_block_number_offset'
        """
    )

    # REFRESH EVERY 10 YEAR + EMPTY: no automatic refresh; every refresh below is triggered manually.
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv}
            REFRESH EVERY 10 YEAR APPEND INCREMENTAL
            TO {tgt} EMPTY
            AS SELECT k FROM {src}
        """
    )

    # Round 1: commit rows 0..4 and refresh. The advanced cursor is committed inside the catalog snapshot.
    node.query(f"INSERT INTO {src} SELECT number FROM numbers(5)")
    node.query(f"SYSTEM REFRESH VIEW {mv}")
    node.query(f"SYSTEM WAIT VIEW {mv}")
    assert node.query(f"SELECT count(), uniqExact(k) FROM {tgt}").strip() == "5\t5"

    # Restart wipes in-memory RefreshTask state; only the cursor persisted in the catalog snapshot
    # summary can let the next refresh resume instead of re-reading from the beginning.
    node.restart_clickhouse()

    # Round 2: commit rows 5..9. If the cursor survived (catalog), only the new rows are appended ->
    # 10 rows, 10 distinct (exactly-once). If it were lost, round 2 re-reads all 10 -> 15 rows.
    node.query(f"INSERT INTO {src} SELECT number FROM numbers(5, 5)")
    node.query(f"SYSTEM REFRESH VIEW {mv}")
    node.query(f"SYSTEM WAIT VIEW {mv}")
    assert node.query(f"SELECT count(), uniqExact(k) FROM {tgt}").strip() == "10\t10"

    node.query(f"DROP TABLE {mv}")
    node.query(f"DROP TABLE {src}")


def test_drop_mv_with_unreachable_target(started_cluster):
    # DROP of a view must not depend on its `TO` table in a catalog that cannot be reached.
    node = started_cluster.instances["node1"]

    uid = uuid.uuid4().hex[:12]
    namespace = f"mv_unreachable_ns_{uid}"
    tgt_table = f"mv_unreachable_tgt_{uid}"
    mv = f"mv_unreachable_mv_{uid}"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, tgt_table, "(k Int64)")
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv}
            REFRESH EVERY 10 YEAR APPEND
            TO {CATALOG_NAME}.`{namespace}.{tgt_table}` EMPTY
            AS SELECT toInt64(1) AS k
        """
    )

    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")
    try:
        # SYNC waits for the background part of the drop, which calls `drop` of the view.
        node.query(f"DROP TABLE {mv} SYNC")
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")


def test_rename_mv_source_with_unreachable_target(started_cluster):
    # Renaming the source of a non-incremental view must not depend on its `TO` table in a catalog that cannot be reached.
    node = started_cluster.instances["node1"]

    uid = uuid.uuid4().hex[:12]
    namespace = f"mv_src_unreachable_ns_{uid}"
    tgt_table = f"mv_src_unreachable_tgt_{uid}"
    src = f"mv_src_unreachable_src_{uid}"
    mv = f"mv_src_unreachable_mv_{uid}"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(started_cluster, node, namespace, tgt_table, "(k Int64)")
    node.query(f"CREATE TABLE {src} (k Int64) ENGINE = MergeTree ORDER BY k")
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv}
            REFRESH EVERY 10 YEAR APPEND
            TO {CATALOG_NAME}.`{namespace}.{tgt_table}` EMPTY
            AS SELECT k FROM {src}
        """
    )

    node.query("SYSTEM ENABLE FAILPOINT datalake_try_get_table_throw")
    try:
        node.query(f"RENAME TABLE {src} TO {src}_moved")
    finally:
        node.query("SYSTEM DISABLE FAILPOINT datalake_try_get_table_throw")

    node.query(f"DROP TABLE {mv} SYNC")
    node.query(f"DROP TABLE {src}_moved SYNC")


def test_catalog_commit_conflict_reaches_caller_at_once(started_cluster):
    node = started_cluster.instances["node1"]

    test_ref = f"test_catalog_commit_conflict_{uuid.uuid4()}"
    table_name = f"{test_ref}_table"
    root_namespace = f"{test_ref}_namespace"
    table_ref = f"{CATALOG_NAME}.`{root_namespace}.{table_name}`"

    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    create_clickhouse_iceberg_table(
        started_cluster, node, root_namespace, table_name, "(x Int64)"
    )

    # The failpoint holds the first insert right before its commit, so the second insert commits first
    # and the first one commits against a stale parent and is refused with `409`.
    failpoint = "iceberg_writes_pause_before_commit"
    insert_settings = {
        "allow_insert_into_iceberg": 1,
        "write_full_path_in_iceberg_metadata": 1,
    }
    query_id = uuid.uuid4().hex
    node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        paused_insert = executor.submit(
            node.query,
            f"INSERT INTO {table_ref} SELECT number FROM numbers(3000000)",
            query_id=query_id,
            settings=insert_settings,
            timeout=120,
        )
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        node.query(
            f"INSERT INTO {table_ref} SELECT number FROM numbers(1000000)",
            settings=insert_settings,
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        paused_insert.result(timeout=120)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        executor.shutdown(wait=True)

    node.query("SYSTEM FLUSH LOGS system.text_log")

    conflicts, http_requests = map(
        int,
        node.query(
            f"""
            SELECT
                countIf(logger_name LIKE 'RestCatalog%' AND message LIKE '%updateMetadata conflict%'),
                countIf(logger_name = 'ReadWriteBufferFromHTTP')
            FROM system.text_log
            WHERE query_id = '{query_id}' AND message LIKE '%409%'
            """
        ).split(),
    )

    assert conflicts, (
        "no writer was refused, so nothing about conflict handling was exercised"
    )
    assert http_requests == conflicts, (
        f"{conflicts} refused commit(s) cost {http_requests} catalog requests, so a conflict is "
        f"resent with backoff instead of being handed back to the sink at once"
    )

    assert int(node.query(f"SELECT count() FROM {table_ref}")) == 4000000
    node.query(f"DROP DATABASE IF EXISTS {CATALOG_NAME}")


DROP_PARTITION_SETTINGS = {"allow_insert_into_iceberg": 1}


def create_drop_partition_catalog_table(catalog, namespace, table_name):
    schema = Schema(
        NestedField(field_id=1, name="a", field_type=LongType(), required=False),
        NestedField(field_id=2, name="b", field_type=StringType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(
            source_id=1,
            field_id=1000,
            transform=IdentityTransform(),
            name="a",
        )
    )
    catalog.create_namespace(namespace)
    create_table(
        catalog,
        namespace,
        table_name,
        schema=schema,
        partition_spec=partition_spec,
        sort_order=SortOrder(),
    )


def test_drop_partition_catalog_backed(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition"

    create_drop_partition_catalog_table(catalog, namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"

    for row in [(1, "x"), (2, "y"), (3, "z")]:
        node.query(
            f"INSERT INTO {qualified} VALUES {row}",
            settings=DROP_PARTITION_SETTINGS,
        )
    node.query(
        f"ALTER TABLE {qualified} DROP PARTITION 2",
        settings=DROP_PARTITION_SETTINGS,
    )
    assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n3"

    # Recreate the database so ClickHouse rereads the metadata location from the catalog.
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n3"


def test_drop_partition_catalog_concurrent_insert_survives(started_cluster):
    node = started_cluster.instances["node1"]
    catalog = load_catalog_impl(started_cluster)
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition_concurrent"

    create_drop_partition_catalog_table(catalog, namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"

    node.query(
        f"INSERT INTO {qualified} VALUES (1, 'before-drop-1'), (1, 'before-drop-2')",
        settings=DROP_PARTITION_SETTINGS,
    )
    node.query(
        f"INSERT INTO {qualified} VALUES (2, 'keep')",
        settings=DROP_PARTITION_SETTINGS,
    )
    node.query("SYSTEM ENABLE FAILPOINT iceberg_drop_partition_pause_after_discovery")

    executor = ThreadPoolExecutor(max_workers=3)
    try:
        wait_future = executor.submit(
            lambda: node.query(
                "SYSTEM WAIT FAILPOINT iceberg_drop_partition_pause_after_discovery PAUSE",
                timeout=60,
            )
        )
        drop_future = executor.submit(
            lambda: node.query(
                f"ALTER TABLE {qualified} DROP PARTITION 1",
                settings=DROP_PARTITION_SETTINGS,
                timeout=120,
            )
        )
        wait_future.result(timeout=60)

        node.query(
            f"INSERT INTO {qualified} VALUES (1, 'inserted-during-drop')",
            settings=DROP_PARTITION_SETTINGS,
        )
        node.query("SYSTEM DISABLE FAILPOINT iceberg_drop_partition_pause_after_discovery")
        drop_future.result(timeout=120)
    finally:
        try:
            node.query("SYSTEM DISABLE FAILPOINT iceberg_drop_partition_pause_after_discovery")
        except Exception:
            pass
        executor.shutdown(wait=False)

    expected = "1\tinserted-during-drop\n2\tkeep"
    assert node.query(f"SELECT a, b FROM {qualified} ORDER BY a, b").strip() == expected

    # Reread the catalog location and verify that the committed state is unchanged.
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    assert node.query(f"SELECT a, b FROM {qualified} ORDER BY a, b").strip() == expected


# (id, schema, PARTITION BY, rows, partition key value, pass the value bare instead of in `tuple(...)`).
# The drop predicate is always `<PARTITION BY> = <partition key value>`.
DROP_PARTITION_TRANSFORM_CASES = [
    ("identity_scalar", "(a Int64, b String)", "identity(a)", "(1, 'x'), (2, 'y'), (3, 'z')", "2", True),
    ("identity_tuple", "(a Int64, b String)", "identity(a)", "(1, 'x'), (2, 'y'), (3, 'z')", "2", False),
    ("bucket", "(id Int64, k String)", "icebergBucket(4, k)", "(1, 'apple'), (2, 'banana'), (3, 'cherry')", "icebergBucket(4, 'banana')", False),
    ("truncate_literal", "(id Int64, k String)", "icebergTruncate(3, k)", "(1, 'apple'), (2, 'apricot'), (3, 'banana')", "'app'", True),
    ("truncate_expr", "(id Int64, k String)", "icebergTruncate(3, k)", "(1, 'apple'), (2, 'apricot'), (3, 'banana')", "icebergTruncate(3, 'apricot')", False),
    ("year", "(id Int64, d Date)", "toYearNumSinceEpoch(d)", "(1, '2024-03-15'), (2, '2025-01-10')", "toYearNumSinceEpoch(toDate('2024-06-01'))", False),
    ("month", "(id Int64, d Date)", "toMonthNumSinceEpoch(d)", "(1, '2025-01-05'), (2, '2025-02-10')", "toMonthNumSinceEpoch(toDate('2025-01-15'))", False),
    ("day", "(id Int64, d Date)", "toRelativeDayNum(d)", "(1, '2025-05-01'), (2, '2025-05-02')", "toRelativeDayNum(toDate('2025-05-01'))", False),
    ("hour", "(id Int64, ts DateTime)", "toRelativeHourNum(ts)", "(1, '2025-05-19 10:15:00'), (2, '2025-05-19 11:00:00')", "toRelativeHourNum(toDateTime('2025-05-19 10:30:00'))", False),
]


@pytest.mark.parametrize(
    "schema,partition_by,rows,key,bare",
    [pytest.param(*case[1:], id=case[0]) for case in DROP_PARTITION_TRANSFORM_CASES],
)
def test_drop_partition_catalog_transforms(
    started_cluster, schema, partition_by, rows, key, bare
):
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = f"drop_partition_{uuid.uuid4().hex[:8]}"

    load_catalog_impl(started_cluster).create_namespace(namespace)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    # `create_clickhouse_iceberg_table` cannot express PARTITION BY, which sits between ENGINE and SETTINGS.
    node.query(
        f"""
        CREATE TABLE {CATALOG_NAME}.`{namespace}.{table_name}` {schema}
        ENGINE = IcebergS3('http://minio1:9001/warehouse-rest/{table_name}/', '{minio_access_key}', '{minio_secret_key}')
        PARTITION BY {partition_by}
        SETTINGS iceberg_format_version = 2
        """,
        settings={
            "allow_experimental_database_iceberg": 1,
            "write_full_path_in_iceberg_metadata": 1,
        },
    )

    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    select = f"SELECT * FROM {qualified} ORDER BY ALL"
    predicate = f"{partition_by} = {key}"

    node.query(f"INSERT INTO {qualified} VALUES {rows}", settings=DROP_PARTITION_SETTINGS)
    expected = node.query(f"SELECT * FROM {qualified} WHERE NOT ({predicate}) ORDER BY ALL")
    assert int(node.query(f"SELECT count() FROM {qualified} WHERE {predicate}").strip()), (
        "target partition is empty, the scenario proves nothing"
    )

    drop_expr = key if bare else f"tuple({key})"
    node.query(
        f"ALTER TABLE {qualified} DROP PARTITION {drop_expr}",
        settings=DROP_PARTITION_SETTINGS,
    )
    assert node.query(select) == expected

    # Reread the pointer from the catalog to confirm the commit is durable.
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    assert node.query(select) == expected


def test_drop_partition_catalog_no_matching_files(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition_no_match"

    create_drop_partition_catalog_table(load_catalog_impl(started_cluster), namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"

    node.query(
        f"INSERT INTO {qualified} VALUES (1, 'x'), (2, 'y')",
        settings=DROP_PARTITION_SETTINGS,
    )
    count_snapshots = (
        "SELECT count() FROM system.iceberg_history "
        f"WHERE database = '{CATALOG_NAME}' AND table = '{namespace}.{table_name}'"
    )
    snapshots_before = node.query(count_snapshots)

    # Nothing matches, so the drop is a no-op and must not commit a snapshot.
    node.query(
        f"ALTER TABLE {qualified} DROP PARTITION 99", settings=DROP_PARTITION_SETTINGS
    )
    assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n2"
    assert node.query(count_snapshots) == snapshots_before


def test_drop_partition_catalog_without_snapshot(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition_no_snapshot"

    create_drop_partition_catalog_table(load_catalog_impl(started_cluster), namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"

    # Never written to, so there is no snapshot to drop from.
    node.query(
        f"ALTER TABLE {qualified} DROP PARTITION 1", settings=DROP_PARTITION_SETTINGS
    )
    assert node.query(f"SELECT count() FROM {qualified}").strip() == "0"


def test_drop_partition_catalog_parallel_replicas(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition_parallel_replicas"

    create_drop_partition_catalog_table(load_catalog_impl(started_cluster), namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"

    node.query(
        f"INSERT INTO {qualified} VALUES (1, 'x'), (2, 'y'), (3, 'z')",
        settings=DROP_PARTITION_SETTINGS,
    )
    # With parallel replicas the catalog table is served by `StorageObjectStorageCluster`.
    node.query(
        f"ALTER TABLE {qualified} DROP PARTITION 2",
        settings={
            **DROP_PARTITION_SETTINGS,
            "parallel_replicas_for_cluster_engines": 1,
            "enable_parallel_replicas": 2,
            "cluster_for_parallel_replicas": "cluster_simple",
        },
    )
    assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n3"

    # Reread the metadata location from the catalog to confirm the commit is durable.
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n3"


def test_drop_partition_catalog_through_alias(started_cluster):
    node = started_cluster.instances["node1"]
    namespace = f"clickhouse_{uuid.uuid4()}"
    table_name = "drop_partition_alias"

    create_drop_partition_catalog_table(load_catalog_impl(started_cluster), namespace, table_name)
    create_clickhouse_iceberg_database(started_cluster, node, CATALOG_NAME)
    qualified = f"{CATALOG_NAME}.`{namespace}.{table_name}`"
    alias = f"default.drop_partition_alias_{uuid.uuid4().hex[:8]}"

    node.query(
        f"INSERT INTO {qualified} VALUES (1, 'x'), (2, 'y'), (3, 'z')",
        settings=DROP_PARTITION_SETTINGS,
    )
    node.query(f"CREATE TABLE {alias} ENGINE = Alias('{CATALOG_NAME}', '{namespace}.{table_name}')")
    try:
        # The catalog builds a new storage object for each lookup, so the alias checks and drops on two different ones.
        node.query(f"ALTER TABLE {alias} DROP PARTITION 2", settings=DROP_PARTITION_SETTINGS)
        assert node.query(f"SELECT a FROM {qualified} ORDER BY a").strip() == "1\n3"
    finally:
        # `Alias` registers a dependency on its target, so drop it before a later test recreates the catalog database.
        node.query(f"DROP TABLE IF EXISTS {alias}")


# ---------------------------------------------------------------------------
# Resource soak tests
#
# Each test repeats one workload `SOAK_ITERATIONS` times and checks that what the server holds (memory, file descriptors, threads, cache sizes, retained background tasks) and what each operation costs (object storage requests, catalog HTTP requests, per-query memory) do not grow from an early window of iterations to a late one. See `helpers/resource_soak.py` for the method and the tolerances. They live in this module to reuse its cluster, as they need only MinIO and the local REST catalog.
#
# The motivating case is memory that grows with repeated `DataLakeCatalog` queries of tables that keep receiving snapshots from another engine.
# ---------------------------------------------------------------------------

# The default keeps the cost of a CI run small; set `DATALAKE_SOAK_ITERATIONS` for a longer soak.
SOAK_ITERATIONS = soak_iterations("DATALAKE_SOAK_ITERATIONS", default=20)
SOAK_S3_EVENTS = ["S3GetObject", "S3HeadObject", "S3ListObjects", "S3PutObject", "S3DeleteObjects"]
# The REST catalog is reached over pooled HTTP sessions, so these count the catalog requests of a query.
SOAK_CATALOG_EVENTS = ["HTTPConnectionsCreated", "HTTPConnectionsReused"]
SOAK_WRITE_SETTINGS = {"allow_insert_into_iceberg": 1, "write_full_path_in_iceberg_metadata": 1}
SOAK_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="ts", field_type=TimestampType(), required=False),
    NestedField(field_id=3, name="ts_utc", field_type=TimestamptzType(), required=False),
    NestedField(field_id=4, name="payload", field_type=StringType(), required=False),
)


def _soak_rows(first, count):
    ts = datetime(2026, 1, 1, 12)
    return pa.Table.from_pylist(
        [{"id": first + k, "ts": ts, "ts_utc": ts.replace(tzinfo=pytz.UTC), "payload": "x" * 100} for k in range(count)],
        schema=pa.schema(
            [("id", pa.int64()), ("ts", pa.timestamp("us")), ("ts_utc", pa.timestamp("us", tz="UTC")), ("payload", pa.string())]
        ),
    )


def _soak_create_external_table(started_cluster, rows):
    namespace = f"soak_{uuid.uuid4().hex[:10]}"
    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    table = catalog.create_table(identifier=f"{namespace}.t", schema=SOAK_SCHEMA, location=f"s3://warehouse-rest/{namespace}/t")
    if rows:
        table.append(_soak_rows(0, rows))
    return namespace, table


def test_soak_catalog_insert_and_read(started_cluster):
    """`INSERT` into a catalog table, then `SHOW TABLES`, `DESCRIBE` and reads of it, `SOAK_ITERATIONS` times.

    Every `INSERT` adds a data file, a manifest and a snapshot, so the table metadata grows linearly. What must not grow is the number of object storage and catalog requests of one operation: it must read the latest metadata and the new manifest, not every earlier one again, and the metadata cache must serve the rest. The point read filters on a value that only the newest data file holds, so min-max pruning keeps its data reads constant too."""
    node = started_cluster.instances["node1"]
    namespace, _ = _soak_create_external_table(started_cluster, rows=0)
    database = f"soak_insert_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(started_cluster, node, database)
    table = f"{database}.`{namespace}.t`"

    log = QueryLog(node, "catalog_insert_read")
    sampler = ResourceSampler(node, metrics=["IcebergMetadataFilesCacheBytes", "HTTPConnectionsTotal", "StorageConnectionsTotal", "GlobalThread"])
    for i in range(SOAK_ITERATIONS):
        log.query("insert", i, f"INSERT INTO {table} SELECT {i}, '2026-01-01 12:00:00', '2026-01-01 12:00:00', repeat('x', 100)", settings=SOAK_WRITE_SETTINGS)
        assert f"{namespace}.t" in log.query("show_tables", i, f"SHOW TABLES FROM {database}")
        assert "DateTime64(6)" in log.query("describe", i, f"DESCRIBE TABLE {table}")
        assert log.query("count", i, f"SELECT count() FROM {table}").strip() == str(i + 1)
        assert log.query("point_read", i, f"SELECT id FROM {table} WHERE id = {i}").strip() == str(i)
        sampler.sample(i)

    sampler.log_summary(table)
    for operation in ["insert", "show_tables", "describe", "count", "point_read"]:
        log.assert_constant_per_iteration(
            operation,
            SOAK_CATALOG_EVENTS + SOAK_S3_EVENTS,
            SOAK_ITERATIONS,
            require_nonzero={"insert": ["S3PutObject"], "point_read": ["S3GetObject"]}.get(operation, []),
        )
    sampler.assert_bounded(cache_metrics=["IcebergMetadataFilesCacheBytes"])
    node.query(f"DROP DATABASE {database}")


def test_soak_catalog_read_with_external_snapshots(started_cluster):
    """`SHOW TABLES`, `DESCRIBE` and reads through a catalog database while another writer appends a snapshot every few iterations.

    This is the shape of the motivating case: refreshable views read catalog tables that keep receiving snapshots from another engine. Every new snapshot is a new metadata file, so per-snapshot state that is kept instead of replaced grows with the number of snapshots. Timestamp columns are included because resolving their types is one path that reads and caches table metadata."""
    node = started_cluster.instances["node1"]
    namespace, iceberg_table = _soak_create_external_table(started_cluster, rows=1)
    rows = 1
    database = f"soak_read_{uuid.uuid4().hex[:8]}"
    create_clickhouse_iceberg_database(started_cluster, node, database)
    table = f"{database}.`{namespace}.t`"

    log = QueryLog(node, "catalog_read")
    sampler = ResourceSampler(node, metrics=["IcebergMetadataFilesCacheBytes", "HTTPConnectionsTotal", "StorageConnectionsTotal", "GlobalThread"])
    for i in range(SOAK_ITERATIONS):
        if i > 0 and i % 5 == 0:
            iceberg_table.append(_soak_rows(rows, 1))
            rows += 1
        assert f"{namespace}.t" in log.query("show_tables", i, f"SHOW TABLES FROM {database}")
        assert "DateTime64(6, \\'UTC\\')" in log.query("describe", i, f"DESCRIBE TABLE {table}")
        assert log.query("count", i, f"SELECT count() FROM {table}").strip() == str(rows)
        assert log.query("point_read", i, f"SELECT id FROM {table} WHERE id = 0").strip() == "0"
        sampler.sample(i)

    sampler.log_summary(table)
    for operation in ["show_tables", "describe", "count", "point_read"]:
        log.assert_constant_per_iteration(
            operation,
            SOAK_CATALOG_EVENTS + SOAK_S3_EVENTS,
            SOAK_ITERATIONS,
            require_nonzero=["S3GetObject"] if operation == "point_read" else [],
        )
    sampler.assert_bounded(cache_metrics=["IcebergMetadataFilesCacheBytes"])
    node.query(f"DROP DATABASE {database}")


def test_soak_catalog_database_lifecycle(started_cluster):
    """Create a catalog database, read through it and drop it, `SOAK_ITERATIONS` times.

    Each database owns a catalog client with its own HTTP sessions and credentials. A client that outlives its `DROP DATABASE` leaks its connections and memory once per cycle."""
    node = started_cluster.instances["node1"]
    namespace, _ = _soak_create_external_table(started_cluster, rows=3)
    prefix = f"soak_lifecycle_{uuid.uuid4().hex[:6]}"
    sampler = ResourceSampler(node, metrics=["HTTPConnectionsTotal", "StorageConnectionsTotal", "GlobalThread"])
    for i in range(SOAK_ITERATIONS):
        database = f"{prefix}_{i}"
        create_clickhouse_iceberg_database(started_cluster, node, database)
        assert node.http_query(f"SELECT count() FROM {database}.`{namespace}.t`").strip() == "3"
        node.query(f"DROP DATABASE {database} SYNC")
        sampler.sample(i)

    sampler.log_summary("database lifecycle")
    sampler.assert_bounded()
    assert node.query(f"SELECT count() FROM system.databases WHERE startsWith(name, '{prefix}')").strip() == "0"


# Every `INSERT` into a `DeltaLake` table leaves about ten more established connections to object storage and several threads, held by the table until `DROP TABLE`, beyond the 10 entries of its snapshot cache. Remove the mark once that is fixed: being strict, it turns red then.
@pytest.mark.xfail(reason="every INSERT into a DeltaLake table leaks connections and threads until DROP TABLE", strict=True)
def test_soak_delta_lake_insert_and_read(started_cluster):
    """`INSERT` into a `DeltaLake` table, then reads of it, `SOAK_ITERATIONS` times.

    The reader is the Rust Delta kernel, whose allocations `MemoryTracking` does not see, so the resident memory checked by `ResourceSampler.assert_bounded` is what covers it. Each table snapshot and each write transaction builds its own kernel engine with its own object store client, so `DeltaLakeSnapshotCacheSizeElements` is sampled too."""
    node = started_cluster.instances["node1"]
    table = f"soak_delta_{uuid.uuid4().hex[:8]}"
    settings = {"allow_delta_lake_writes": 1, "allow_delta_lake_create_table": 1}
    # A checkpoint bounds what later snapshots replay, so the table gets an interval that no iteration reaches, like a table whose writers never checkpoint.
    schema = {"type": "struct", "fields": [{"name": "id", "type": "long", "nullable": False, "metadata": {}}, {"name": "payload", "type": "string", "nullable": False, "metadata": {}}]}
    metadata = {
        "id": str(uuid.uuid4()),
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json.dumps(schema),
        "partitionColumns": [],
        "configuration": {"delta.checkpointInterval": str(SOAK_ITERATIONS + 1)},
        "createdTime": int(time.time() * 1000),
    }
    commit_0 = "\n".join(json.dumps(action) for action in [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}, {"metaData": metadata}])
    _put_s3_object_bytes(started_cluster.minio_client, "warehouse-rest", f"soak_delta/{table}/_delta_log/00000000000000000000.json", commit_0.encode())
    node.query(
        f"CREATE TABLE {table} (id Int64, payload String) "
        f"ENGINE = DeltaLake('http://minio1:9001/warehouse-rest/soak_delta/{table}/', '{minio_access_key}', '{minio_secret_key}')",
        settings=settings,
    )

    log = QueryLog(node, "delta_insert_read")
    sampler = ResourceSampler(node, metrics=["DeltaLakeSnapshotCacheSizeElements", "StorageConnectionsTotal", "GlobalThread"])
    for i in range(SOAK_ITERATIONS):
        log.query("insert", i, f"INSERT INTO {table} SELECT {i}, repeat('x', 100)", settings=settings)
        assert log.query("count", i, f"SELECT count() FROM {table}").strip() == str(i + 1)
        assert log.query("point_read", i, f"SELECT id FROM {table} WHERE id = {i}").strip() == str(i)
        sampler.sample(i)

    sampler.log_summary(table)
    # The Delta kernel reads the log through its own object store client, so the `S3*` events count only what ClickHouse itself reads and writes. The point read is not checked for constant requests: it reads every data file, as data files are not skipped by their statistics here.
    log.assert_constant_per_iteration("insert", SOAK_S3_EVENTS, SOAK_ITERATIONS, require_nonzero=["S3PutObject"])
    log.assert_constant_per_iteration("count", SOAK_S3_EVENTS, SOAK_ITERATIONS)
    log.assert_constant_per_iteration("point_read", [], SOAK_ITERATIONS)
    sampler.assert_bounded()
    node.query(f"DROP TABLE {table}")
