import os
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import read_metadata, write_metadata

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = "/etc/clickhouse-server/config.d"

cluster = ClickHouseCluster(__file__)

# Stores a new `CREATE TABLE ... AS merge(...)` as a `Merge` table (the default), and requires the `TABLE ENGINE` grant.
node_on = cluster.add_instance(
    "node_on",
    main_configs=["configs/cluster.xml", "configs/table_engines_require_grant.xml"],
    with_zookeeper=True,
)

# Stores the query as written. The migration tests restart it.
node_off = cluster.add_instance(
    "node_off",
    main_configs=["configs/cluster.xml", "configs/setting_off.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

nodes = (node_on, node_off)

ENGINE_FORM = "ENGINE = Merge('default', '^src_')"
FUNCTION_FORM = "AS merge('default', '^src_')"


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


def add_configs(node, *names):
    for name in names:
        node.copy_file_to_container(
            os.path.join(SCRIPT_DIR, "configs", name), f"{CONFIG_DIR}/{name}"
        )


def remove_configs(node, *names):
    for name in names:
        node.exec_in_container(["rm", "-f", f"{CONFIG_DIR}/{name}"])


def fill_source(node):
    # `src_1` is a `Memory` table: it is empty after a restart.
    node.query("TRUNCATE TABLE default.src_1")
    node.query("INSERT INTO default.src_1 VALUES (1)")


def restart(node):
    node.restart_clickhouse()
    fill_source(node)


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

    for node in nodes:
        node.query("SYSTEM SYNC DATABASE REPLICA rdb")

        create_from_on = show_create(node, "rdb.t_from_on")
        assert ENGINE_FORM in create_from_on
        assert "AS merge" not in create_from_on

        create_from_off = show_create(node, "rdb.t_from_off")
        assert "AS merge('^src_')" in create_from_off
        assert "ENGINE" not in create_from_off

    for node in nodes:
        node.query("DROP DATABASE rdb SYNC")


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


def test_migration_at_restart(started_cluster):
    node_off.query("DROP TABLE IF EXISTS default.t_mig SYNC")
    node_off.query("CREATE TABLE default.t_mig AS merge(currentDatabase(), '^src_')")

    try:
        # Without the setting a restart keeps the definition.
        restart(node_off)
        assert FUNCTION_FORM in show_create(node_off, "default.t_mig")

        add_configs(node_off, "migration_on.xml")
        restart(node_off)
        create = show_create(node_off, "default.t_mig")
        assert ENGINE_FORM in create
        assert "AS merge" not in create
        assert node_off.query("SELECT count() FROM default.t_mig") == "1\n"
        assert node_off.contains_in_log("t_mig. is rewritten from")
    finally:
        remove_configs(node_off, "migration_on.xml")
        restart(node_off)

    # The definition stays rewritten without the setting.
    create = show_create(node_off, "default.t_mig")
    assert ENGINE_FORM in create
    assert "AS merge" not in create

    node_off.query("DROP TABLE default.t_mig SYNC")


def test_migration_skips_replicated_database(started_cluster):
    for node in nodes:
        node.query("DROP DATABASE IF EXISTS rdb SYNC")

    zookeeper_path = f"/test/rdb_{uuid.uuid4()}"
    node_on.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_on')"
    )
    node_off.query(
        f"CREATE DATABASE rdb ENGINE = Replicated('{zookeeper_path}', 's1', 'r_off')"
    )

    # `node_off` stores the query as written, and so does the other replica.
    node_off.query("CREATE TABLE rdb.t_mig_rdb AS merge('default', '^src_')")
    node_on.query("SYSTEM SYNC DATABASE REPLICA rdb")
    for node in nodes:
        assert FUNCTION_FORM in show_create(node, "rdb.t_mig_rdb")

    add_configs(node_off, "migration_on.xml")
    try:
        restart(node_off)

        assert FUNCTION_FORM in show_create(node_off, "rdb.t_mig_rdb")
        assert not node_off.contains_in_log("t_mig_rdb. is rewritten from")

        keeper_definition = node_on.query(
            f"SELECT value FROM system.zookeeper WHERE path = '{zookeeper_path}/metadata' AND name = 't_mig_rdb'"
        )
        assert "AS merge(" in keeper_definition

        # The replica did not have to recover: no table was moved away.
        for node in nodes:
            node.query("SYSTEM SYNC DATABASE REPLICA rdb")
            assert FUNCTION_FORM in show_create(node, "rdb.t_mig_rdb")
            assert (
                node.query(
                    "SELECT count() FROM system.databases WHERE name = 'rdb_broken_tables'"
                )
                == "0\n"
            )
    finally:
        remove_configs(node_off, "migration_on.xml")
        restart(node_off)
        for node in nodes:
            node.query("DROP DATABASE IF EXISTS rdb SYNC")


def test_migration_keeps_union_system_log_table(started_cluster):
    add_configs(node_off, "migration_on.xml", "migration_union_logs.xml")
    try:
        # The union table is created when the log is flushed.
        restart(node_off)
        node_off.query("SYSTEM FLUSH LOGS query_log")
        assert "AS merge(" in show_create(node_off, "system.all_query_log")

        # It is loaded with the migration on, and the next flush checks that the server still owns it.
        restart(node_off)
        node_off.query("SYSTEM FLUSH LOGS query_log")
        assert "AS merge(" in show_create(node_off, "system.all_query_log")
        assert not node_off.contains_in_log("all_query_log. is rewritten from")
        assert not node_off.contains_in_log("was not created by the")
    finally:
        remove_configs(node_off, "migration_on.xml", "migration_union_logs.xml")
        restart(node_off)


def test_migration_keeps_expression(started_cluster):
    node_off.query("DROP TABLE IF EXISTS default.t_expr SYNC")

    source_metadata_path = node_off.query(
        "SELECT metadata_path FROM system.tables WHERE database = 'default' AND name = 'src_1'"
    ).strip()
    metadata_path = os.path.join(os.path.dirname(source_metadata_path), "t_expr.sql")

    # A definition as an older server stored it: the argument is still an expression. A new query stores its value.
    definition = (
        "ATTACH TABLE _ UUID '10000000-0000-4000-8000-000000143471' (x UInt8) "
        "AS merge(getMacro('src_db'), '^src_')"
    )

    add_configs(node_off, "migration_on.xml", "macros_src_db.xml")
    try:
        node_off.stop_clickhouse()
        write_metadata(node_off, metadata_path, definition)
        node_off.start_clickhouse()
        fill_source(node_off)

        # The value of the macro on this server is not written into the definition.
        stored = read_metadata(node_off, metadata_path)
        assert "AS merge(getMacro('src_db'), '^src_')" in stored
        assert "ENGINE" not in stored
        assert node_off.contains_in_log("t_expr. is kept as written")
        assert node_off.query("SELECT count() FROM default.t_expr") == "1\n"
    finally:
        # The table goes first: it cannot load without the macro.
        node_off.query("DROP TABLE IF EXISTS default.t_expr SYNC")
        remove_configs(node_off, "migration_on.xml", "macros_src_db.xml")
        restart(node_off)
