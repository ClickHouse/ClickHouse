import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Stores a new `CREATE TABLE ... AS merge(...)` as a `Merge` table (the default), and requires the `TABLE ENGINE` grant.
node_on = cluster.add_instance(
    "node_on",
    main_configs=["configs/cluster.xml", "configs/table_engines_require_grant.xml"],
    with_zookeeper=True,
)

# Stores the query as written.
node_off = cluster.add_instance(
    "node_off",
    main_configs=["configs/cluster.xml", "configs/setting_off.xml"],
    with_zookeeper=True,
)

nodes = (node_on, node_off)

ENGINE_FORM = "ENGINE = Merge('default', '^src_')"
FUNCTION_FORM = "AS merge('default', '^src_')"

ICEBERG_PATH = "/var/lib/clickhouse/user_files/ice_3b/"
DELTA_PATH = "/var/lib/clickhouse/user_files/delta_3b/"
DELTA_SETTINGS = {
    "allow_delta_lake_create_table": 1,
    "allow_delta_lake_writes": 1,
}


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for node in nodes:
            node.query("CREATE TABLE default.src_1 (x UInt8) ENGINE = Memory")
            node.query("INSERT INTO default.src_1 VALUES (1)")
        yield cluster
    finally:
        cluster.shutdown()


def show_create(node, table):
    return node.query(f"SHOW CREATE TABLE {table} FORMAT TSVRaw")


def test_create(started_cluster):
    for node in nodes:
        node.query("DROP TABLE IF EXISTS default.t_plain SYNC")
        node.query("CREATE TABLE default.t_plain AS merge(currentDatabase(), '^src_')")
        assert node.query("SELECT count() FROM default.t_plain") == "1\n"

    create_on = show_create(node_on, "default.t_plain")
    assert ENGINE_FORM in create_on
    assert "AS merge" not in create_on

    create_off = show_create(node_off, "default.t_plain")
    assert FUNCTION_FORM in create_off
    assert "ENGINE" not in create_off

    for node in nodes:
        node.query("DROP TABLE default.t_plain SYNC")


def test_on_cluster(started_cluster):
    for table in ("t_from_on", "t_from_off"):
        node_on.query(f"DROP TABLE IF EXISTS default.{table} ON CLUSTER c SYNC")

    # The initiator decides: the hosts store the query that it sent.
    node_on.query(
        "CREATE TABLE default.t_from_on ON CLUSTER c AS merge(currentDatabase(), '^src_')"
    )
    node_off.query(
        "CREATE TABLE default.t_from_off ON CLUSTER c AS merge(currentDatabase(), '^src_')"
    )

    for node in nodes:
        create_from_on = show_create(node, "default.t_from_on")
        assert ENGINE_FORM in create_from_on
        assert "AS merge" not in create_from_on

        create_from_off = show_create(node, "default.t_from_off")
        assert FUNCTION_FORM in create_from_off
        assert "ENGINE" not in create_from_off

    for table in ("t_from_on", "t_from_off"):
        node_on.query(f"DROP TABLE default.{table} ON CLUSTER c SYNC")


def test_replicated_database(started_cluster):
    for node in nodes:
        node.query("DROP DATABASE IF EXISTS rdb SYNC")

    zookeeper_path = f"/test/rdb_{uuid.uuid4()}"
    node_on.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_on')"
    )
    node_off.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_off')"
    )

    # One-argument `merge` takes the current database of the session, here `default`.
    node_on.query("CREATE TABLE rdb.t_from_on AS merge('^src_')")
    node_off.query("CREATE TABLE rdb.t_from_off AS merge('^src_')")
    # The engine takes the arguments of this function as they are written.
    node_on.query("CREATE TABLE rdb.t_fuzz_query AS fuzzQuery('SELECT 1', 500, 5)")

    for node in nodes:
        node.query("SYSTEM SYNC DATABASE REPLICA rdb")

        create_from_on = show_create(node, "rdb.t_from_on")
        assert ENGINE_FORM in create_from_on
        assert "AS merge" not in create_from_on

        create_from_off = show_create(node, "rdb.t_from_off")
        assert "AS merge('^src_')" in create_from_off
        assert "ENGINE" not in create_from_off

        create_fuzz_query = show_create(node, "rdb.t_fuzz_query")
        assert "ENGINE = FuzzQuery('SELECT 1', 500, 5)" in create_fuzz_query
        assert "AS fuzzQuery" not in create_fuzz_query

    for node in nodes:
        node.query("DROP DATABASE rdb SYNC")


def test_iceberg_reads_existing_table(started_cluster):
    for node in nodes:
        node.query("DROP DATABASE IF EXISTS rdb SYNC")
        node.query("DROP TABLE IF EXISTS default.t_ice SYNC")
        node.query("DROP TABLE IF EXISTS default.ice_src SYNC")
        node.exec_in_container(["bash", "-c", f"rm -rf {ICEBERG_PATH}"], user="root")
        node.query(
            f"CREATE TABLE default.ice_src (x Int64) ENGINE = IcebergLocal('{ICEBERG_PATH}', 'Parquet')"
        )

    def check(table):
        for node in nodes:
            create = show_create(node, table)
            assert "ENGINE = IcebergLocal(" in create
            assert "`x` Int64" in create

    # No host gets a column list: each one reads the columns of the Iceberg table that it has, and creates nothing.
    node_on.query(
        f"CREATE TABLE default.t_ice ON CLUSTER c AS icebergLocal('{ICEBERG_PATH}', 'Parquet')"
    )
    check("default.t_ice")

    zookeeper_path = f"/test/rdb_{uuid.uuid4()}"
    node_on.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_on')"
    )
    node_off.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_off')"
    )

    node_on.query(f"CREATE TABLE rdb.t_ice AS icebergLocal('{ICEBERG_PATH}', 'Parquet')")
    node_off.query("SYSTEM SYNC DATABASE REPLICA rdb")
    check("rdb.t_ice")

    node_on.query("DROP TABLE default.t_ice ON CLUSTER c SYNC")
    for node in nodes:
        node.query("DROP DATABASE rdb SYNC")
        node.query("DROP TABLE default.ice_src SYNC")
        node.exec_in_container(["bash", "-c", f"rm -rf {ICEBERG_PATH}"], user="root")


def test_delta_lake_host_does_not_write(started_cluster):
    if node_on.is_built_with_memory_sanitizer():
        pytest.skip("MSan builds do not have delta-kernel-rs")

    node_on.query("DROP TABLE IF EXISTS default.t_delta ON CLUSTER c SYNC")
    node_on.query("DROP TABLE IF EXISTS default.delta_src SYNC")
    for node in nodes:
        node.exec_in_container(["bash", "-c", f"rm -rf {DELTA_PATH}"], user="root")

    # Only `node_on` has the Delta Lake table.
    node_on.query(
        f"CREATE TABLE default.delta_src (id Int32, name String) ENGINE = DeltaLakeLocal('{DELTA_PATH}', Parquet)",
        settings=DELTA_SETTINGS,
    )
    node_on.query(
        "INSERT INTO default.delta_src VALUES (1, 'a')", settings=DELTA_SETTINGS
    )

    # The settings of the query reach `node_off`. With a column list, they would let it write a new table.
    _, error = node_on.query_and_get_answer_with_error(
        f"CREATE TABLE default.t_delta ON CLUSTER c AS deltaLakeLocal('{DELTA_PATH}')",
        settings=DELTA_SETTINGS,
    )

    assert "ENGINE = DeltaLakeLocal(" in show_create(node_on, "default.t_delta")
    node_off.exec_in_container(
        ["bash", "-c", f"test ! -e {DELTA_PATH}_delta_log"], user="root"
    )
    assert "node_off" in error

    node_on.query("DROP TABLE IF EXISTS default.t_delta ON CLUSTER c SYNC")
    node_on.query("DROP TABLE default.delta_src SYNC")
    for node in nodes:
        node.exec_in_container(["bash", "-c", f"rm -rf {DELTA_PATH}"], user="root")


def test_on_cluster_initiator_without_database(started_cluster):
    for node in nodes:
        node.query("DROP DATABASE IF EXISTS db3b SYNC")
    node_off.query("CREATE DATABASE db3b")

    # `node_on` does not have the database, so it does not know its engine: it sends the query as written.
    error = node_on.query_and_get_error(
        "CREATE TABLE db3b.t_null ON CLUSTER c AS null('x UInt8')"
    )
    assert "UNKNOWN_DATABASE" in error

    create = node_off.query_with_retry(
        "SHOW CREATE TABLE db3b.t_null FORMAT TSVRaw", retry_count=120, sleep_time=0.5
    )
    assert "AS `null`(" in create
    assert "ENGINE" not in create

    node_off.query("DROP DATABASE db3b SYNC")


def test_table_engine_grant(started_cluster):
    node_on.query("DROP TABLE IF EXISTS default.t_grant SYNC")
    node_on.query("DROP USER IF EXISTS u_engine")
    node_on.query("CREATE USER u_engine")
    node_on.query("GRANT CREATE TABLE ON default.* TO u_engine")

    # With an explicit column list, the query reads no source table. It needs the grant for the engine that it stores.
    query = "CREATE TABLE default.t_grant (x UInt8) AS merge('default', '^src_')"
    error = node_on.query_and_get_error(query, user="u_engine")
    assert "ACCESS_DENIED" in error
    assert "TABLE ENGINE ON Merge" in error

    node_on.query("GRANT TABLE ENGINE ON Merge TO u_engine")
    node_on.query(query, user="u_engine")
    assert ENGINE_FORM in show_create(node_on, "default.t_grant")

    node_on.query("DROP TABLE default.t_grant SYNC")
    node_on.query("DROP USER u_engine")
