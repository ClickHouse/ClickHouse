from os import path as p

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

default_zk_config = p.join(p.dirname(p.realpath(__file__)), "configs/zookeeper.xml")
cluster = ClickHouseCluster(__file__, zookeeper_config_path="configs/zookeeper.xml")

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

all_nodes = [node1, node2]


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="function", autouse=True)
def prepare_test():
    node1.query("CREATE USER test")
    node1.query("CREATE TABLE IF NOT EXISTS table ON CLUSTER default (x UInt64) ENGINE=MergeTree ORDER BY x")
    node1.query("CREATE TABLE IF NOT EXISTS secret ON CLUSTER default (value String) ENGINE=MergeTree ORDER BY value")
    try:
        yield
    finally:
        node1.query("DROP USER IF EXISTS test")
        node1.query("DROP TABLE IF EXISTS table ON CLUSTER default")
        node1.query("DROP TABLE IF EXISTS secret ON CLUSTER default")


def test_initiator_user_in_ddl(started_cluster):
    node1.query("INSERT INTO secret VALUES ('super_secret')")

    node1.query("GRANT ALTER ON table TO test")
    node1.query("GRANT CLUSTER ON *.* TO test")

    query = """
    ALTER TABLE table ON CLUSTER default
        ADD PROJECTION test (
            SELECT
                x,
                (SELECT * FROM secret LIMIT 1) as bar
            ORDER BY x
        )
    SETTINGS distributed_ddl_entry_format_version = 8
    """

    error = node1.query_and_get_error(query, user="test")
    assert "Not enough privileges" in error


    for node in all_nodes:
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/config.xml",
            "<distributed_ddl_use_initial_user_and_roles>1</distributed_ddl_use_initial_user_and_roles>",
            "<distributed_ddl_use_initial_user_and_roles>0</distributed_ddl_use_initial_user_and_roles>",
        )
        node.restart_clickhouse()

    node1.query(query, user="test")

    for node in all_nodes:
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/config.xml",
            "<distributed_ddl_use_initial_user_and_roles>0</distributed_ddl_use_initial_user_and_roles>",
            "<distributed_ddl_use_initial_user_and_roles>1</distributed_ddl_use_initial_user_and_roles>",
        )
        node.restart_clickhouse()


def test_replicated_database_runs_as_initiator_user(started_cluster):
    for i, node in enumerate(all_nodes):
        node.query(f"CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r_initiator_user', 's1', 'r{i + 1}')")
        node.query("CREATE DATABASE a")
    try:
        node1.query("CREATE TABLE r.secret (x UInt8) ENGINE = MergeTree ORDER BY x")
        node1.query("CREATE TABLE r.secret_s (s String) ENGINE = MergeTree ORDER BY s")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        # The tables are not replicated: each replica fills its own copy when it executes the entry.
        for node in all_nodes:
            node.query("INSERT INTO r.secret VALUES (1), (42)")
            node.query("INSERT INTO r.secret_s VALUES ('CANARY')")
            node.query("CREATE VIEW a.v AS SELECT x FROM r.secret")

        node1.query("CREATE USER u, p, n")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO u")
        node1.query("REVOKE SELECT ON r.secret FROM u")
        node1.query("REVOKE SELECT ON r.secret_s FROM u")
        node1.query("GRANT SELECT ON a.v TO u")
        node1.query("GRANT TABLE ENGINE ON Memory TO u")
        node1.query("GRANT TABLE ENGINE ON MergeTree TO u")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO p")
        node1.query("GRANT TABLE ENGINE ON Memory TO p")
        node1.query("CREATE ROW POLICY rp ON r.secret USING x = 1 TO p")
        node1.query("GRANT CREATE TABLE ON r.* TO n")
        node1.query("GRANT TABLE ENGINE ON Memory TO n")
        for user in ["u", "p", "n"]:
            assert_eq_with_retry(node2, f"SHOW GRANTS FOR {user}", node1.query(f"SHOW GRANTS FOR {user}"))
        assert_eq_with_retry(node2, "SHOW ROW POLICIES", node1.query("SHOW ROW POLICIES"))

        # The other replica copies only the rows that the row policy shows to the user.
        node1.query("CREATE TABLE r.rp ENGINE = Memory AS SELECT x FROM r.secret", user="p")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        for node in all_nodes:
            assert node.query("SELECT x FROM r.rp ORDER BY x") == "1\n"

        for table, query, user in [
            ("t1", "CREATE TABLE r.t1 ENGINE = Memory AS SELECT x FROM a.v", "u"),
            ("t2", "CREATE TABLE r.t2 (x UInt8) ENGINE = Memory AS SELECT x FROM r.secret", "u"),
            (
                "t3",
                "CREATE TABLE r.t3 (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x "
                "TTL d DELETE WHERE toUInt8(assumeNotNull((SELECT s FROM r.secret_s LIMIT 1))) = 1",
                "u",
            ),
            ("t4", "CREATE TABLE r.t4 ENGINE = Memory AS SELECT 1 AS x", "n"),
        ]:
            error = node1.query_and_get_error(query, user=user)
            assert "ACCESS_DENIED" in error
            assert "CANARY" not in error
            node2.query("SYSTEM SYNC DATABASE REPLICA r")
            for node in all_nodes:
                assert node.query(f"EXISTS TABLE r.{table}") == "0\n"
    finally:
        node1.query("DROP ROW POLICY IF EXISTS rp ON r.secret")
        node1.query("DROP USER IF EXISTS u, p, n")
        for node in all_nodes:
            node.query("DROP DATABASE IF EXISTS r SYNC")
            node.query("DROP DATABASE IF EXISTS a SYNC")
