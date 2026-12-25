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
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "s1", "replica": "r1"},
    stay_alive=True,
)

node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "s1", "replica": "r2"},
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

    node1.query("GRANT ALTER, SELECT ON table TO test")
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


def test_initiator_user_in_nested_distributed_query(started_cluster):
    query = "CREATE TABLE t ON CLUSTER node1_only ENGINE = MergeTree ORDER BY x AS SELECT x FROM dist"
    settings = {"distributed_ddl_entry_format_version": 8}
    try:
        node2.query("CREATE TABLE src (x UInt32) ENGINE = MergeTree ORDER BY x")
        node2.query("INSERT INTO src SELECT number FROM numbers(10)")
        node1.query("CREATE TABLE dist (x UInt32) ENGINE = Distributed(node2_with_secret, default, src)")

        node1.query("CREATE USER reader, reader_without_grant")
        node1.query("CREATE ROW POLICY reader_policy ON src USING x < 5 TO reader")
        node1.query("GRANT CLUSTER ON *.* TO reader, reader_without_grant")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON t TO reader, reader_without_grant")
        node1.query("GRANT SELECT ON dist TO reader, reader_without_grant")
        node1.query("GRANT SELECT ON src TO reader")
        assert_eq_with_retry(
            node2,
            "SELECT (SELECT count() FROM system.users WHERE name IN ('reader', 'reader_without_grant')), "
            "(SELECT count() FROM system.row_policies WHERE short_name = 'reader_policy'), "
            "(SELECT count() FROM system.grants WHERE user_name = 'reader' AND table = 'src')",
            "2\t1\t1",
        )

        node1.query(query, user="reader", settings=settings)
        assert node1.query("SELECT count() FROM t") == "5\n"
        node1.query("DROP TABLE t SYNC")

        error = node1.query_and_get_error(query, user="reader_without_grant", settings=settings)
        assert "ACCESS_DENIED" in error

        node1.query("DROP TABLE IF EXISTS t SYNC")
        # The initiator's own query holds its only slot while it waits for the entry.
        node1.query(
            "CREATE TABLE t ON CLUSTER node1_only (x UInt32) ENGINE = MergeTree ORDER BY x",
            user="reader",
            settings={**settings, "max_concurrent_queries_for_user": 1, "distributed_ddl_task_timeout": 30},
        )
        assert node1.query("EXISTS TABLE t") == "1\n"
    finally:
        node1.query("DROP TABLE IF EXISTS t SYNC")
        node1.query("DROP TABLE IF EXISTS dist SYNC")
        node2.query("DROP TABLE IF EXISTS src SYNC")
        node1.query("DROP ROW POLICY IF EXISTS reader_policy ON src")
        node1.query("DROP USER IF EXISTS reader, reader_without_grant")


def test_on_cluster_runs_as_initiator_user_at_any_entry_version(started_cluster):
    node1.query("INSERT INTO secret VALUES ('super_secret')")
    # The initiator checks only SELECT on the view; the hosts read its body.
    node1.query("CREATE VIEW default.v ON CLUSTER default SQL SECURITY INVOKER AS SELECT value FROM secret")
    node1.query("GRANT CLUSTER ON *.* TO test")
    node1.query("GRANT CREATE TABLE, INSERT, SELECT ON default.copied TO test")
    node1.query("GRANT SELECT ON default.v TO test")
    node1.query("GRANT TABLE ENGINE ON Memory TO test")
    assert_eq_with_retry(node2, "SHOW GRANTS FOR test", node1.query("SHOW GRANTS FOR test"))
    query = "CREATE TABLE default.copied ON CLUSTER default ENGINE = Memory AS SELECT value FROM v"
    try:
        for settings in [{}, {"distributed_ddl_entry_format_version": 5}]:
            error = node1.query_and_get_error(query, user="test", settings=settings)
            assert "Not enough privileges" in error
            assert "super_secret" not in error
            for node in all_nodes:
                assert node.query("EXISTS TABLE default.copied") == "0\n"

        node1.query("GRANT SELECT ON default.secret TO test")
        assert_eq_with_retry(node2, "SHOW GRANTS FOR test", node1.query("SHOW GRANTS FOR test"))
        node1.query(query, user="test")
        assert node1.query("SELECT value FROM default.copied") == "super_secret\n"
    finally:
        node1.query("DROP TABLE IF EXISTS default.copied ON CLUSTER default SYNC")
        node1.query("DROP VIEW IF EXISTS default.v ON CLUSTER default SYNC")


def test_replicated_database_runs_as_initiator_user(started_cluster):
    for i, node in enumerate(all_nodes):
        node.query(f"CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r_initiator_user', 's1', 'r{i + 1}')")
        node.query("CREATE DATABASE a")
    try:
        node1.query("CREATE TABLE r.secret (x UInt8) ENGINE = MergeTree ORDER BY x")
        node1.query("CREATE TABLE r.secret_s (s String) ENGINE = MergeTree ORDER BY s")
        node1.query("CREATE TABLE r.owned (owner String, x UInt8) ENGINE = MergeTree ORDER BY x")
        node1.query("CREATE TABLE r.owned_a (owner String, x UInt8) ENGINE = MergeTree ORDER BY x")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        # The tables are not replicated: each replica fills its own copy when it executes the entry.
        for node in all_nodes:
            node.query("INSERT INTO r.secret VALUES (1), (42)")
            node.query("INSERT INTO r.secret_s VALUES ('CANARY')")
            node.query("INSERT INTO r.owned VALUES ('c', 1), ('other', 42)")
            node.query("INSERT INTO r.owned_a VALUES ('d', 7), ('other', 42)")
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
        node1.query("CREATE ROLE rq")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO rq")
        node1.query("GRANT TABLE ENGINE ON Memory TO rq")
        node1.query("CREATE ROW POLICY rpq ON r.secret USING x = 42 TO rq")
        node1.query("CREATE USER q")
        node1.query("GRANT rq TO q")
        node1.query("SET DEFAULT ROLE NONE TO q")
        node1.query("CREATE USER c")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO c")
        node1.query("GRANT TABLE ENGINE ON Memory TO c")
        node1.query("GRANT TABLE ENGINE ON MergeTree TO c")
        node1.query("CREATE ROW POLICY rc ON r.owned USING owner = currentUser() TO c")
        node1.query("CREATE USER d")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO d")
        node1.query("GRANT TABLE ENGINE ON Memory TO d")
        node1.query("GRANT TABLE ENGINE ON MergeTree TO d")
        node1.query("CREATE ROW POLICY ra ON r.owned_a USING owner != authenticatedUser() TO d")
        for user in ["u", "p", "n", "q", "rq", "c", "d"]:
            assert_eq_with_retry(node2, f"SHOW GRANTS FOR {user}", node1.query(f"SHOW GRANTS FOR {user}"))
        assert_eq_with_retry(node2, "SHOW CREATE USER q", node1.query("SHOW CREATE USER q"))
        assert_eq_with_retry(node2, "SHOW ROW POLICIES", node1.query("SHOW ROW POLICIES"))

        # The other replica copies only the rows that the row policy shows to the user.
        node1.query("CREATE TABLE r.rp ENGINE = Memory AS SELECT x FROM r.secret", user="p")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        for node in all_nodes:
            assert node.query("SELECT x FROM r.rp ORDER BY x") == "1\n"

        # The other replica also uses the role that the user activated.
        node1.query("SET ROLE rq; CREATE TABLE r.t5 ENGINE = Memory AS SELECT x FROM r.secret", user="q")
        expected = node1.query("SET ROLE rq; SELECT x FROM r.secret ORDER BY x", user="q")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        for node in all_nodes:
            assert node.query("SELECT x FROM r.t5 ORDER BY x") == expected

        # A row policy on `currentUser()` sees the user, on the replica that runs the entry as the submitting user (t8) too.
        node1.query("CREATE TABLE r.t7 ENGINE = Memory AS SELECT x FROM r.owned", user="c")
        node1.query(
            "CREATE TABLE r.t8 (x UInt8) ENGINE = MergeTree ORDER BY x "
            "SETTINGS disk = disk(type = local, path = '/var/lib/clickhouse/custom_disks/t8/') AS SELECT x FROM r.owned",
            user="c",
        )
        expected = node1.query("SELECT x FROM r.owned ORDER BY x", user="c")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        copied = {(node.name, t): node.query(f"SELECT x FROM r.{t} ORDER BY x") for node in all_nodes for t in ["t7", "t8"]}
        assert copied == {key: expected for key in copied}

        # The same for `authenticatedUser()`.
        node1.query("CREATE TABLE r.t9 ENGINE = Memory AS SELECT x FROM r.owned_a", user="d")
        node1.query(
            "CREATE TABLE r.t10 (x UInt8) ENGINE = MergeTree ORDER BY x "
            "SETTINGS disk = disk(type = local, path = '/var/lib/clickhouse/custom_disks/t10/') AS SELECT x FROM r.owned_a",
            user="d",
        )
        expected = node1.query("SELECT x FROM r.owned_a ORDER BY x", user="d")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        copied = {(node.name, t): node.query(f"SELECT x FROM r.{t} ORDER BY x") for node in all_nodes for t in ["t9", "t10"]}
        assert copied == {key: expected for key in copied}

        # The entry cannot store a user name with a tab or a line feed. The native client refuses such a name, HTTP does not.
        node1.query("CREATE USER 'tab\\tuser'")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO 'tab\\tuser'")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON default.t12 TO 'tab\\tuser'")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON default.t13 TO 'tab\\tuser'")
        node1.query("GRANT CLUSTER ON *.* TO 'tab\\tuser'")
        node1.query("GRANT TABLE ENGINE ON Memory TO 'tab\\tuser'")
        assert_eq_with_retry(node2, "SHOW GRANTS FOR 'tab\\tuser'", node1.query("SHOW GRANTS FOR 'tab\\tuser'"))
        error = node1.http_query_and_get_error(
            "CREATE TABLE r.t11 ENGINE = Memory AS SELECT 1 AS x", method="POST", user="tab\tuser"
        )
        assert "NOT_IMPLEMENTED" in error
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        for node in all_nodes:
            assert node.query("EXISTS TABLE r.t11") == "0\n"
        # An ON CLUSTER entry stores the user too, whatever distributed_ddl_entry_format_version is.
        for table, version in [("t12", 8), ("t13", 5)]:
            error = node1.http_query_and_get_error(
                f"CREATE TABLE default.{table} ON CLUSTER node1_only ENGINE = Memory AS SELECT 1 AS x",
                method="POST",
                params={"distributed_ddl_entry_format_version": version},
                user="tab\tuser",
            )
            assert "NOT_IMPLEMENTED" in error
            assert node1.query(f"EXISTS TABLE default.{table}") == "0\n"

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
            ("t6", "CREATE TABLE r.t6 ENGINE = Memory AS SELECT x FROM r.secret", "q"),
        ]:
            error = node1.query_and_get_error(query, user=user)
            assert "ACCESS_DENIED" in error
            assert "CANARY" not in error
            node2.query("SYSTEM SYNC DATABASE REPLICA r")
            for node in all_nodes:
                assert node.query(f"EXISTS TABLE r.{table}") == "0\n"
    finally:
        node1.query("DROP ROW POLICY IF EXISTS rp, rpq ON r.secret")
        node1.query("DROP ROW POLICY IF EXISTS rc ON r.owned")
        node1.query("DROP ROW POLICY IF EXISTS ra ON r.owned_a")
        node1.query("DROP USER IF EXISTS u, p, n, q, c, d")
        node1.query("DROP USER IF EXISTS 'tab\\tuser'")
        node1.query("DROP TABLE IF EXISTS default.t13 SYNC")
        node1.query("DROP ROLE IF EXISTS rq")
        for node in all_nodes:
            node.query("DROP DATABASE IF EXISTS r SYNC")
            node.query("DROP DATABASE IF EXISTS a SYNC")


def test_replicated_database_refresh_under_row_policy(started_cluster):
    for i, node in enumerate(all_nodes):
        node.query(
            f"CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r_refresh_row_policy', 's1', 'r{i + 1}') "
            "SETTINGS max_retries_before_automatic_recovery = 0"
        )
    try:
        node1.query("CREATE USER w")
        node1.query("GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON r.* TO w")
        node1.query("CREATE ROW POLICY rw ON r.target USING x = 1 TO w")
        node1.query("CREATE ROW POLICY rd ON r.target USING 1 TO default")
        assert_eq_with_retry(node2, "SHOW GRANTS FOR w", node1.query("SHOW GRANTS FOR w"))
        assert_eq_with_retry(node2, "SHOW ROW POLICIES", node1.query("SHOW ROW POLICIES"))

        node1.query("CREATE TABLE r.src (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x")
        node1.query("INSERT INTO r.src VALUES (0), (1), (2)")
        node1.query("CREATE TABLE r.target (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x")
        node1.query(
            "CREATE MATERIALIZED VIEW r.rmv REFRESH EVERY 1 HOUR TO r.target "
            "DEFINER = w SQL SECURITY DEFINER AS SELECT x FROM r.src"
        )
        node1.query("SYSTEM REFRESH VIEW r.rmv")
        node1.query("SYSTEM WAIT VIEW r.rmv")
        node2.query("SYSTEM SYNC DATABASE REPLICA r", timeout=120)
        node2.query("SYSTEM SYNC REPLICA r.target")

        for node in all_nodes:
            assert node.query("SELECT count() FROM r.target") == "3\n"
        assert node1.query("SELECT exception FROM system.view_refreshes WHERE database = 'r' AND view = 'rmv'") == "\n"
    finally:
        for node in all_nodes:
            node.query("DROP DATABASE IF EXISTS r SYNC")
        node1.query("DROP ROW POLICY IF EXISTS rw, rd ON r.target")
        node1.query("DROP USER IF EXISTS w")


def test_replicated_database_remote_read_from_local_host(started_cluster):
    try:
        node2.query("CREATE TABLE default.src_h (x UInt8) ENGINE = MergeTree ORDER BY x")
        node2.query("INSERT INTO default.src_h VALUES (1), (2)")
        for i, node in enumerate(all_nodes):
            node.query("CREATE TABLE default.dist_h (x UInt8) ENGINE = Distributed(node2_with_secret, default, src_h)")
            node.query(f"CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r_local_host', 's1', 'r{i + 1}')")

        node1.query("CREATE USER h HOST LOCAL")
        node1.query("GRANT CREATE TABLE, INSERT, SELECT ON r.* TO h")
        node1.query("GRANT TABLE ENGINE ON Memory TO h")
        node1.query("GRANT SELECT ON default.dist_h TO h")
        node1.query("GRANT SELECT ON default.src_h TO h")
        assert_eq_with_retry(node2, "SHOW GRANTS FOR h", node1.query("SHOW GRANTS FOR h"))
        assert_eq_with_retry(node2, "SHOW CREATE USER h", node1.query("SHOW CREATE USER h"))

        # A `HOST LOCAL` user connects only from the node itself.
        def query_as_h(query):
            return node1.exec_in_container(["clickhouse", "client", "--user", "h", "--query", query])

        expected = query_as_h("SELECT x FROM default.dist_h ORDER BY x")
        query_as_h("CREATE TABLE r.th ENGINE = Memory AS SELECT x FROM default.dist_h")
        node2.query("SYSTEM SYNC DATABASE REPLICA r")
        for node in all_nodes:
            assert node.query("SELECT x FROM r.th ORDER BY x") == expected
    finally:
        for node in all_nodes:
            node.query("DROP DATABASE IF EXISTS r SYNC")
            node.query("DROP TABLE IF EXISTS default.dist_h SYNC")
        node2.query("DROP TABLE IF EXISTS default.src_h SYNC")
        node1.query("DROP USER IF EXISTS h")
