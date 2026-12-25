#!/usr/bin/env python3

import time
import uuid

import pytest

from helpers.config_cluster import minio_access_key, minio_secret_key
from test_database_delta.test import (
    create_unity_schema,
    execute_multiple_spark_queries,
    start_unity_catalog_cluster,
    UNITY_SESSION_SETTINGS,
    USE_V2_VALUES,
)


@pytest.fixture(scope="module")
def started_cluster():
    # MinIO is only used by `test_create_delta_table_writes_initial_log`
    # to exercise the `ENGINE = DeltaLake('http://...', user, password)`
    # path through the new create-table FFI. None of the Unity-Catalog
    # tests depend on it.
    yield from start_unity_catalog_cluster(__file__, with_minio=True)


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_snapshot_version(started_cluster, use_v2):
    """
    Test table in delta lake catalog with CDF settings
    (delta_lake_snapshot_start_version, delta_lake_snapshot_end_version).
    Checks that schema is correctly processed at each version after being altered.
    """
    node1 = started_cluster.instances["node1"]
    table_name = f"test_snapshot_version_{uuid.uuid4()}".replace("-", "_")
    table_path = f"/var/lib/clickhouse/user_files/tmp/{table_name}"
    db_name = f"db_{table_name}"
    schema_name = f"schema_{table_name}"

    def idempotent_insert(txn_version, insert_query):
        # Delta skips a write whose txnAppId/txnVersion pair is already in the log,
        # so a retry after a hang cannot add a commit to the history asserted below.
        return [
            f"SET spark.databricks.delta.write.txnAppId={table_name}",
            f"SET spark.databricks.delta.write.txnVersion={txn_version}",
            insert_query,
        ]

    def insert_and_get_table_versions(txn_version, insert_query):
        # DESCRIBE HISTORY is read-only, so the batch stays safe to retry.
        history = execute_multiple_spark_queries(
            node1,
            idempotent_insert(txn_version, insert_query)
            + [f"DESCRIBE HISTORY {schema_name}.{table_name}"],
            retry_on_timeout=True,
        )
        # DESCRIBE HISTORY rows have 15 columns; the `SET` rows of the same batch have 2.
        rows = [line.strip().split("\t") for line in history.splitlines() if line.strip()]
        versions = sorted(
            (r[0].strip() for r in rows if len(r) >= 10 and r[0].strip().isdigit()),
            key=int,
        )
        print("Versions found:", versions)
        return versions

    schema = "event_date DATE, data STRING"
    create_query = f"""CREATE TABLE IF NOT EXISTS {schema_name}.{table_name} ({schema})
USING Delta location '{table_path}'
TBLPROPERTIES (
  delta.enableChangeDataFeed = true
)"""
    # Combine schema creation, table creation and initial insert into a single
    # Spark invocation to avoid multiple slow JVM startups.
    execute_multiple_spark_queries(
        node1,
        [f"CREATE SCHEMA IF NOT EXISTS {schema_name}", create_query]
        + idempotent_insert(
            1,
            f"insert into {schema_name}.{table_name} SELECT to_date('2024-10-01', 'yyyy-MM-dd'), 'hello'",
        ),
        retry_on_timeout=True,
    )

    # Create table with columns `event_date`, `data`
    node1.query(
        f"""
drop database if exists {db_name};
create database {db_name}
engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog')
settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, use_unity_catalog_v2={use_v2}
        """,
        settings=UNITY_SESSION_SETTINGS,
    )

    # Validate data at version 1
    data_v1 = (
        node1.query(
            f"SELECT event_date, data, _commit_version FROM {db_name}.`{schema_name}.{table_name}`",
            settings={"delta_lake_snapshot_start_version": 1},
        )
        .strip()
        .split("\t")
    )

    assert data_v1[0] == "2024-10-01"
    assert data_v1[1] == "hello"
    assert data_v1[2] == "1"

    # Commit new data at version 2 and check what commit versions we have now
    assert insert_and_get_table_versions(
        2,
        f"insert into {schema_name}.{table_name} SELECT to_date('2024-10-02', 'yyyy-MM-dd'), 'world'",
    ) == ["0", "1", "2"]

    # Validate data at version 2
    data_v2 = (
        node1.query(
            f"""
SELECT event_date, data, _commit_version
FROM {db_name}.`{schema_name}.{table_name}`
            """,
            settings={"delta_lake_snapshot_start_version": 2},
        )
        .strip()
        .split("\t")
    )

    assert data_v2[0] == "2024-10-02"
    assert data_v2[1] == "world"
    assert data_v2[2] == "2"

    # Validate schema at version 2
    data_v2 = (
        node1.query(
            f"""
SELECT event_date, data, _commit_version
FROM {db_name}.`{schema_name}.{table_name}`
            """,
            settings={"delta_lake_snapshot_start_version": 2},
        )
        .strip()
        .split("\t")
    )

    assert data_v2[0] == "2024-10-02"
    assert data_v2[1] == "world"
    assert data_v2[2] == "2"

    # Commit new data at version 3
    assert insert_and_get_table_versions(
        3,
        f"insert into {schema_name}.{table_name} SELECT to_date('2024-10-03', 'yyyy-MM-dd'), 'from', 'Pepe' as name",
    ) == ["0", "1", "2", "3"]

    # Validate data between versions 1 and 2
    data_raw = node1.query(
        f"""
    SELECT event_date, data, _commit_version
    FROM {db_name}.`{schema_name}.{table_name}`
    ORDER BY _commit_version
        """,
        settings={
            "delta_lake_snapshot_start_version": 1,
            "delta_lake_snapshot_end_version": 2,
        },
    ).strip()
    data_raw = [line.split("\t") for line in data_raw.splitlines()]
    data_v1_v2 = [item for row in data_raw for item in row]

    assert data_v1_v2[0] == "2024-10-01"
    assert data_v1_v2[1] == "hello"
    assert data_v1_v2[2] == "1"
    assert data_v1_v2[3] == "2024-10-02"
    assert data_v1_v2[4] == "world"
    assert data_v1_v2[5] == "2"

    # Validate data at version 3
    data_raw_v3 = node1.query(
        f"""
    SELECT event_date, data, name, _commit_version
    FROM {db_name}.`{schema_name}.{table_name}`
        """,
        settings={
            "delta_lake_snapshot_start_version": 3,
            "delta_lake_snapshot_end_version": 3,
        },
    ).strip()

    data_v3 = [line.split("\t") for line in data_raw_v3.splitlines()]
    flat_data_v3 = [item for row in data_v3 for item in row]

    assert flat_data_v3[0] == "2024-10-03"
    assert flat_data_v3[1] == "from"
    assert flat_data_v3[2] == "Pepe"
    assert flat_data_v3[3] == "3"

    # Validate latest schema
    assert (
        "event_date\tNullable(Date32)\t\t\t\t\t\n"
        "data\tNullable(String)\t\t\t\t\t\n"
        "name\tNullable(String)"
        == node1.query(f"DESCRIBE TABLE {db_name}.`{schema_name}.{table_name}`").strip()
    )

    # Validate schema at version 3
    assert (
        "event_date\tNullable(Date32)\t\t\t\t\t\n"
        "data\tNullable(String)\t\t\t\t\t\n"
        "name\tNullable(String)\t\t\t\t\t\n"
        "_change_type\tString\t\t\t\t\t\n"
        "_commit_version\tInt64\t\t\t\t\t\n"
        "_commit_timestamp\tDateTime64(6)"
        == node1.query(
            f"DESCRIBE TABLE {db_name}.`{schema_name}.{table_name}`",
            settings={
                "delta_lake_snapshot_start_version": 3,
            },
        ).strip()
    )

    # Validate schema at version 1 and 2
    assert (
        "event_date\tNullable(Date32)\t\t\t\t\t\n"
        "data\tNullable(String)\t\t\t\t\t\n"
        "_change_type\tString\t\t\t\t\t\n"
        "_commit_version\tInt64\t\t\t\t\t\n"
        "_commit_timestamp\tDateTime64(6)"
        == node1.query(
            f"DESCRIBE TABLE {db_name}.`{schema_name}.{table_name}`",
            settings={
                "delta_lake_snapshot_start_version": 1,
                "delta_lake_snapshot_end_version": 2,
            },
        ).strip()
    )


def test_create_delta_table_writes_initial_log(started_cluster):
    """
    Issue #103155, point 3 (kernel create-table FFI): CREATE TABLE against a
    fresh location must drive the v0.23.0 create-table transaction in
    delta-kernel-rs end-to-end, producing the
    ``_delta_log/00000000000000000000.json`` commit on disk.

    Catalog-free in the style of ``test_partition_columns`` -- we use the
    S3-backed ``ENGINE = DeltaLake('http://...', user, password)`` against
    the cluster's MinIO so the test doesn't depend on Unity Catalog or
    Spark. The relevant call chain that this exercises:

        InterpreterCreateQuery
        -> StorageObjectStorage::ctor (mode=CREATE, is_datalake_query=false)
        -> DataLakeConfiguration::create()
        -> DeltaLakeMetadata::createInitial
        -> DeltaLakeMetadataDeltaKernel::createTable  <-- the new entry point
        -> WriteTransaction::createTable               <-- the new FFI driver
        -> ffi::get_create_table_builder
           ffi::create_table_builder_build
           ffi::create_table_commit

    The schema converter ``buildKernelEngineSchema`` (CH ``NamesAndTypesList``
    -> kernel ``StructType`` via ``ffi::visit_field_*``) is implicitly covered
    by the per-column assertions on the commit JSON below: a regression in
    the visitor would either fail the create or drop a column from the
    Metadata action.

    The stateless test ``04277_create_table_deltalake_schema_types.sh`` covers
    the same code path with a wider type matrix; this integration-test variant
    proves the path also works inside the integration harness (clickhouse +
    real disk, no special test runner).
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = uuid.uuid4().hex[:10]
    bucket = started_cluster.minio_bucket
    table_key = f"create_table_{test_uuid}"
    table_url = (
        f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}/{bucket}/{table_key}/"
    )
    initial_commit_object = f"{table_key}/_delta_log/00000000000000000000.json"

    # Clean any leftover state from prior runs.
    minio_client = started_cluster.minio_client
    for obj in list(minio_client.list_objects(bucket, prefix=table_key + "/", recursive=True)):
        minio_client.remove_object(bucket, obj.object_name)
    node1.query("DROP TABLE IF EXISTS t_dl_initial_log")

    # Sanity: no _delta_log present before the CREATE.
    pre_objects = list(
        minio_client.list_objects(bucket, prefix=f"{table_key}/_delta_log/", recursive=True)
    )
    assert not pre_objects, (
        f"_delta_log unexpectedly present in s3://{bucket}/{table_key}/ before CREATE TABLE"
    )

    # `allow_delta_lake_create_table` gates the CREATE query; `allow_delta_lake_writes`
    # is additionally required to write commit 0 (checked in `DeltaLakeMetadataDeltaKernel::createTable`).
    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        node1.query(
            "CREATE TABLE t_dl_initial_log (id Int32, name String) "
            f"ENGINE = DeltaLake('{table_url}', '{minio_access_key}', '{minio_secret_key}')",
            settings=write_settings,
        )

        # The kernel create-table transaction must have written commit 0.
        try:
            stat = minio_client.stat_object(bucket, initial_commit_object)
        except Exception as e:
            raise AssertionError(
                f"Expected initial Delta commit at s3://{bucket}/{initial_commit_object}; "
                f"the create-table kernel FFI was not driven. ({e!r})"
            )
        size_before = stat.size

        # Read the table back through the kernel reader to confirm the commit
        # is well-formed and the schema round-trips.
        row_count = int(
            node1.query(
                "SELECT count() FROM t_dl_initial_log",
                settings=write_settings,
            ).strip()
        )
        assert row_count == 0

        describe = node1.query(
            "SELECT name, type FROM system.columns WHERE database = currentDatabase() "
            "AND table = 't_dl_initial_log' ORDER BY name",
            settings=write_settings,
        ).strip()
        assert describe == "id\tInt32\nname\tString", describe

        # Commit JSON must carry both the Metadata and Protocol actions plus
        # every declared column name (proves `buildKernelEngineSchema` walked
        # the schema correctly). The columns live in the metaData action's
        # `schemaString` field, which is itself JSON-encoded, so the field
        # names appear with backslash-escaped quotes -- match on that exact
        # form to avoid coincidental hits against the metaData's own `"id"`
        # / `"name"` keys.
        commit_obj = minio_client.get_object(bucket, initial_commit_object)
        try:
            commit_text = commit_obj.read().decode("utf-8")
        finally:
            commit_obj.close()
            commit_obj.release_conn()
        assert '"metaData"' in commit_text, "metaData action missing from commit 0"
        assert '"protocol"' in commit_text, "protocol action missing from commit 0"
        for col in ("id", "name"):
            expected = f'\\"name\\":\\"{col}\\"'
            assert expected in commit_text, (
                f"column `{col}` missing from commit 0 schemaString; "
                f"expected substring {expected!r} in {commit_text!r}"
            )

        # CREATE TABLE IF NOT EXISTS on the same location must be a no-op: the
        # original commit-0 file is preserved (matches the prior
        # attach-against-existing behavior).
        node1.query("DROP TABLE t_dl_initial_log")
        node1.query(
            "CREATE TABLE IF NOT EXISTS t_dl_initial_log (id Int32, name String) "
            f"ENGINE = DeltaLake('{table_url}', '{minio_access_key}', '{minio_secret_key}')",
            settings=write_settings,
        )
        size_after = minio_client.stat_object(bucket, initial_commit_object).size
        assert size_before == size_after, (
            f"Second CREATE TABLE rewrote commit 0 ({size_before} -> {size_after})"
        )
    finally:
        node1.query("DROP TABLE IF EXISTS t_dl_initial_log")
        for obj in list(minio_client.list_objects(bucket, prefix=table_key + "/", recursive=True)):
            minio_client.remove_object(bucket, obj.object_name)


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_create_delta_table_in_unity_catalog(started_cluster, use_v2):
    """
    Issue #103155, point 4 (catalog case): CREATE TABLE inside a Unity-backed
    ``DataLakeCatalog`` database must both

      (a) write the initial ``_delta_log`` via the kernel create-table FFI, and
      (b) register the table with Unity via ``UnityCatalog::createTable``,

    so the freshly created table becomes visible to ``SHOW TABLES`` and
    queryable via ``SELECT`` (``DatabaseDataLake`` keeps no local table list --
    it always asks the catalog). The path exercised:

        InterpreterCreateQuery
        -> StorageObjectStorage::ctor (mode=CREATE, is_datalake_query=false, catalog=Unity)
        -> DataLakeConfiguration::create()
        -> DeltaLakeMetadata::createInitial
           -> DeltaLakeMetadataDeltaKernel::createTable   # writes _delta_log
           -> catalog->createTable(...)                   # UnityCatalog REST POST /tables
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_create_{test_uuid}"
    schema_name = f"create_schema_{test_uuid}"
    table_name = f"created_table_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    # The target Unity schema must exist before ClickHouse can register a table in
    # it (Unity rejects a table create into a missing schema).
    create_unity_schema(node1, schema_name)

    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_database_unity_catalog": 1,
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        node1.query(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` (id Int32, name String) "
            f"ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )

        # (a) commit 0 must exist on disk.
        commit_text = node1.exec_in_container(
            ["bash", "-c", f"cat {location}/_delta_log/00000000000000000000.json"]
        )
        assert '"metaData"' in commit_text, commit_text
        assert '"protocol"' in commit_text, commit_text

        # (b) the table must be visible through the catalog (SHOW TABLES asks Unity).
        tables = node1.query(
            f"SHOW TABLES FROM {db_name} LIKE '{schema_name}%'",
            settings=write_settings,
        ).strip()
        assert f"{schema_name}.{table_name}" in tables, tables

        # ... and queryable through the catalog (freshly created, so empty).
        row_count = int(
            node1.query(
                f"SELECT count() FROM {db_name}.`{schema_name}.{table_name}`",
                settings=write_settings,
            ).strip()
        )
        assert row_count == 0

        # A fresh database handle must also see the table (proves it lives in Unity,
        # not in any per-connection ClickHouse state).
        node1.query(f"DROP DATABASE {db_name}", settings=write_settings)
        node1.query(
            f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
            "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
            f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
            settings={"allow_database_unity_catalog": "1"},
        )
        tables_after = node1.query(
            f"SHOW TABLES FROM {db_name} LIKE '{schema_name}%'",
            settings=write_settings,
        ).strip()
        assert f"{schema_name}.{table_name}" in tables_after, tables_after
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_create_delta_table_in_unity_catalog_escaped_path(started_cluster, use_v2):
    """
    A local table whose directory name contains `%XX`, a non-ASCII byte or `#` must stay readable and writable
    through the catalog: the catalog returns the registered location, which must resolve back to that directory.
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_escaped_{test_uuid}"
    schema_name = f"escaped_schema_{test_uuid}"
    tables = {
        f"percent_{test_uuid}": f"/var/lib/clickhouse/user_files/tmp/{schema_name}/percent_{test_uuid}_%41é",
        f"hash_{test_uuid}": f"/var/lib/clickhouse/user_files/tmp/{schema_name}/hash_{test_uuid}_x#y",
    }

    create_unity_schema(node1, schema_name)

    def create_database():
        node1.query(
            f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
            "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
            f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
            settings={"allow_database_unity_catalog": "1"},
        )

    write_settings = {
        "allow_database_unity_catalog": 1,
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    create_database()
    try:
        for table_name, location in tables.items():
            node1.query(
                f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` (id Int32) ENGINE = DeltaLakeLocal('{location}')",
                settings=write_settings,
            )
            node1.query(
                f"INSERT INTO {db_name}.`{schema_name}.{table_name}` VALUES (1), (2)",
                settings=write_settings,
            )
            assert (
                node1.query(
                    f"SELECT count() FROM {db_name}.`{schema_name}.{table_name}`",
                    settings=write_settings,
                ).strip()
                == "2"
            )
            assert (
                node1.query(
                    f"SELECT arraySort(groupArray(id)) FROM {db_name}.`{schema_name}.{table_name}`",
                    settings=write_settings,
                ).strip()
                == "[1,2]"
            )

        # A fresh database handle reads the locations back from Unity.
        node1.query(f"DROP DATABASE {db_name}", settings=write_settings)
        create_database()
        for table_name in tables:
            assert (
                node1.query(
                    f"SELECT count() FROM {db_name}.`{schema_name}.{table_name}`",
                    settings=write_settings,
                ).strip()
                == "2"
            )
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_register_existing_delta_table_in_unity_catalog(started_cluster, use_v2):
    """
    Onboarding an *existing* Delta table (a `_delta_log` already on storage but not yet in the catalog) into
    a Unity-backed `DataLakeCatalog` database must register it, for both:
      - a columnless `CREATE` (schema inferred from the `_delta_log`), and
      - an explicit-column `CREATE` with `allow_delta_lake_writes = 0` (attach, no commit written).
    Regression for the registration gaps found in review: the columnless path never reached
    `DeltaLakeMetadata::createInitial`, and the explicit-column attach path skipped catalog registration
    whenever writes were disabled.
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_register_{test_uuid}"
    schema_name = f"register_schema_{test_uuid}"
    columnless_table = f"columnless_{test_uuid}"
    attach_table = f"attach_{test_uuid}"
    columnless_creator = f"creator_columnless_{test_uuid}"
    attach_creator = f"creator_attach_{test_uuid}"
    columnless_loc = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{columnless_table}"
    attach_loc = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{attach_table}"

    create_unity_schema(node1, schema_name)
    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    # Attach must not need writes: the `_delta_log` already exists, so no commit is written. Registering it
    # in the catalog is still the create-table path, so it needs `allow_delta_lake_create_table`.
    attach_settings = {
        "allow_delta_lake_writes": 0,
        "allow_delta_lake_create_table": 1,
    }

    def make_unregistered_delta_table(creator, location):
        # A plain (non-catalog) DeltaLakeLocal table writes commit 0 at `location` without registering it
        # in Unity, giving us an existing Delta table to onboard.
        node1.query(
            f"CREATE TABLE default.{creator} (id Int32, name String) ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        node1.query(
            f"INSERT INTO default.{creator} VALUES (1, 'a')", settings=write_settings
        )

    try:
        # (1) columnless CREATE onboards the existing table (schema inferred from the `_delta_log`).
        make_unregistered_delta_table(columnless_creator, columnless_loc)
        node1.query(
            f"CREATE TABLE {db_name}.`{schema_name}.{columnless_table}` ENGINE = DeltaLakeLocal('{columnless_loc}')",
            settings=write_settings,
        )
        tables = node1.query(
            f"SHOW TABLES FROM {db_name} LIKE '{schema_name}%'", settings=write_settings
        ).strip()
        assert f"{schema_name}.{columnless_table}" in tables, tables
        assert (
            int(
                node1.query(
                    f"SELECT count() FROM {db_name}.`{schema_name}.{columnless_table}`",
                    settings=write_settings,
                ).strip()
            )
            == 1
        )

        # (2) explicit-column CREATE with writes OFF onboards the existing table (attach, no commit written).
        make_unregistered_delta_table(attach_creator, attach_loc)
        node1.query(
            f"CREATE TABLE {db_name}.`{schema_name}.{attach_table}` (id Int32, name String) "
            f"ENGINE = DeltaLakeLocal('{attach_loc}')",
            settings=attach_settings,
        )
        tables = node1.query(
            f"SHOW TABLES FROM {db_name} LIKE '{schema_name}%'", settings=write_settings
        ).strip()
        assert f"{schema_name}.{attach_table}" in tables, tables
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )
        node1.query(f"DROP TABLE IF EXISTS default.{columnless_creator}")
        node1.query(f"DROP TABLE IF EXISTS default.{attach_creator}")


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_register_existing_delta_table_missing_namespace(started_cluster, use_v2):
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_missing_ns_{test_uuid}"
    schema_name = f"present_schema_{test_uuid}"
    missing_schema = f"missing_schema_{test_uuid}"
    table_name = f"table_{test_uuid}"
    creator = f"creator_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    create_unity_schema(node1, schema_name)
    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        # An existing Delta table on storage, not yet registered in Unity.
        node1.query(
            f"CREATE TABLE default.{creator} (id Int32) ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )

        # (1) Schema exists, table not registered -> `existsTable` returns false (no throw), so onboarding
        # the existing table succeeds.
        node1.query(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        tables = node1.query(
            f"SHOW TABLES FROM {db_name} LIKE '{schema_name}%'", settings=write_settings
        ).strip()
        assert f"{schema_name}.{table_name}" in tables, tables

        # (2) Schema does not exist -> the pre-create existence check throws a clear "no schema" error
        # rather than reporting the table as absent (which would let CREATE write commit 0 and only then
        # fail in catalog registration).
        error = node1.query_and_get_error(
            f"CREATE TABLE {db_name}.`{missing_schema}.{table_name}` ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        assert "has no schema" in error, error
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )
        node1.query(f"DROP TABLE IF EXISTS default.{creator}")


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_create_table_in_unity_catalog_rejects_default(started_cluster, use_v2):
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_default_{test_uuid}"
    schema_name = f"default_schema_{test_uuid}"
    table_name = f"default_table_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    create_unity_schema(node1, schema_name)
    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        # A catalog-backed table is rebuilt from the registered Delta schema, which cannot carry a DEFAULT
        # expression, so a fresh create with a DEFAULT column is rejected before commit 0 is written.
        error = node1.query_and_get_error(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` (x Int32, y Int32 DEFAULT x + 1) "
            f"ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        assert "DEFAULT" in error, error
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_register_existing_delta_table_preserves_raw_schema(started_cluster, use_v2):
    """
    Attaching an existing Spark-created Delta table into a Unity `DataLakeCatalog` database must register the
    raw Delta schema read from the `_delta_log`, preserving types that the ClickHouse round-trip collapses
    (`binary` -> `String`, `timestamp_ntz` -> `DateTime64`). Regression for review #2/#3 in PR #106011:
    registration previously went through `getTableSchema` (ClickHouse types + read-time snapshot/CDF settings).
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_rawschema_{test_uuid}"
    schema_name = f"rawschema_schema_{test_uuid}"
    table_name = f"rawschema_table_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    # A path-based Spark Delta table (`delta.`<path>``) is written to storage but NOT registered in Unity,
    # so ClickHouse onboards it. Its `binary` and `timestamp_ntz` columns both collapse under the ClickHouse
    # schema round-trip, so they exercise the raw-schema registration path. The target Unity schema must
    # exist for ClickHouse to register the table into it.
    execute_multiple_spark_queries(
        node1,
        [
            f"CREATE SCHEMA IF NOT EXISTS {schema_name}",
            f"CREATE TABLE delta.\\`{location}\\` (b BINARY, t TIMESTAMP_NTZ, s STRING) USING delta",
        ],
        retry_on_timeout=True,
    )

    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
        # A historical snapshot version must be ignored by registration (it always reads the latest schema).
        "delta_lake_snapshot_version": 0,
    }
    try:
        # Columnless attach: schema inferred from the `_delta_log`, and registered raw into Unity.
        node1.query(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )

        # The Unity entry must carry the exact Delta types, not the collapsed ClickHouse ones. Before the fix
        # these would be registered as `string` / `timestamp`.
        registered = ""
        for _ in range(10):
            registered = node1.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"curl -s 'http://localhost:8080/api/2.1/unity-catalog/tables/unity.{schema_name}.{table_name}'",
                ]
            )
            if "binary" in registered and "timestamp_ntz" in registered:
                break
            time.sleep(1)
        assert "binary" in registered, registered
        assert "timestamp_ntz" in registered, registered
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )


@pytest.fixture(scope="module")
def column_mapping_table(started_cluster):
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    schema_name = f"colmap_schema_{test_uuid}"
    table_name = f"colmap_table_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    execute_multiple_spark_queries(
        node1,
        [
            f"CREATE SCHEMA IF NOT EXISTS {schema_name}",
            f"CREATE TABLE delta.\\`{location}\\` (id INT, name STRING) USING delta "
            "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
        ],
        retry_on_timeout=True,
    )
    return schema_name, table_name, location


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_register_existing_delta_table_rejects_column_mapping(started_cluster, column_mapping_table, use_v2):
    """
    A Spark Delta table with column mapping carries per-field `delta.columnMapping.physicalName` metadata
    (consumed by the read path) that the raw-schema helper does not serialize, so registering it into Unity
    would produce a schema differing from the `_delta_log`. Onboarding such a table must be rejected rather
    than silently register a wrong schema. Regression for review #1 in PR #106011.
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_colmap_{test_uuid}"
    schema_name, table_name, location = column_mapping_table

    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        # Onboarding a column-mapped table into the catalog must be rejected, not silently registered.
        error = node1.query_and_get_error(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        assert "column mapping" in error, error
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )


@pytest.fixture(scope="module")
def char_varchar_table(started_cluster):
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    schema_name = f"charvarchar_schema_{test_uuid}"
    table_name = f"charvarchar_table_{test_uuid}"
    location = f"/var/lib/clickhouse/user_files/tmp/{schema_name}/{table_name}"

    execute_multiple_spark_queries(
        node1,
        [
            f"CREATE SCHEMA IF NOT EXISTS {schema_name}",
            f"CREATE TABLE delta.\\`{location}\\` (id INT, name VARCHAR(10)) USING delta",
        ],
        retry_on_timeout=True,
    )
    return schema_name, table_name, location


@pytest.mark.parametrize("use_v2", USE_V2_VALUES)
def test_register_existing_delta_table_rejects_char_varchar(started_cluster, char_varchar_table, use_v2):
    """
    A Spark Delta table with CHAR/VARCHAR columns stores them as `string` with a `__CHAR_VARCHAR_TYPE_STRING`
    field-metadata annotation that the raw-schema helper cannot preserve, so onboarding such a table into a
    Unity catalog must be rejected rather than register a schema differing from the `_delta_log`. Regression
    for review #2 in PR #106011.
    """
    node1 = started_cluster.instances["node1"]
    test_uuid = str(uuid.uuid4()).replace("-", "_")
    db_name = f"unity_charvarchar_{test_uuid}"
    schema_name, table_name, location = char_varchar_table

    node1.query(
        f"create database {db_name} engine DataLakeCatalog('http://localhost:8080/api/2.1/unity-catalog') "
        "settings warehouse = 'unity', catalog_type='unity', vended_credentials=false, "
        f"allow_experimental_delta_kernel_rs=1, use_unity_catalog_v2={use_v2}",
        settings={"allow_database_unity_catalog": "1"},
    )

    write_settings = {
        "allow_delta_lake_writes": 1,
        "allow_delta_lake_create_table": 1,
    }
    try:
        # Onboarding a CHAR/VARCHAR table into the catalog must be rejected, not silently registered as string.
        error = node1.query_and_get_error(
            f"CREATE TABLE {db_name}.`{schema_name}.{table_name}` ENGINE = DeltaLakeLocal('{location}')",
            settings=write_settings,
        )
        assert "CHAR/VARCHAR" in error, error
    finally:
        node1.query(
            f"DROP DATABASE IF EXISTS {db_name}",
            settings={"allow_database_unity_catalog": 1},
        )
