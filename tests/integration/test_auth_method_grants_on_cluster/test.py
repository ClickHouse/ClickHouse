import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

# A bare-table `GRANTS (...)` clause on an authentication method (e.g. `GRANTS (SELECT ON t1)`) must be
# bound to the initiator's current database before the `ON CLUSTER` DDL is shipped. `AddDefaultDatabaseVisitor`
# does not rewrite `ASTAuthenticationData::grants` (they are stored outside the AST children), and a DDL
# worker's current database is not the initiator's (it is `default`). Without the initiator rewrite in
# `InterpreterCreateUserQuery::execute`, each node would rebind the bare table against its own database, so
# the persisted clause would silently diverge between the node that issued the DDL from `db1` and the others,
# which would rebind it against `default`. This test issues the DDL from `db1` and asserts every node persists
# the same `GRANTS (SELECT ON db1.t1)`.
cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.d/clusters.xml"],
    user_configs=["configs/users.d/users.xml"],
    with_zookeeper=True,
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.d/clusters.xml"],
    user_configs=["configs/users.d/users.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/config.d/initiator_user_dictionaries.xml"],
    user_configs=["configs/users.d/users.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

all_nodes = [node1, node2]


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        node1.query("CREATE DATABASE IF NOT EXISTS db1 ON CLUSTER cluster")
        yield cluster
    finally:
        cluster.shutdown()


def assert_grants_on_all_nodes(user, expected_auth_grants):
    for node in all_nodes:
        # `system.users.auth_grants` is the array of the precisely serialized `GRANTS` clause of each
        # authentication method (empty string for a method without a clause).
        assert_eq_with_retry(
            node,
            f"SELECT auth_grants FROM system.users WHERE name = '{user}'",
            expected_auth_grants,
        )
        # `SHOW CREATE USER` must render the same bound clause on every node.
        assert "GRANTS (SELECT ON db1.t1)" in node.query(f"SHOW CREATE USER {user}")


def test_create_user_on_cluster_binds_initiator_database(started_cluster):
    node1.query("DROP USER IF EXISTS u_create ON CLUSTER cluster")

    # Issued from `db1`, with a bare-table grant. Every node must persist `db1.t1`, not its own `default.t1`.
    node1.query(
        "CREATE USER u_create ON CLUSTER cluster IDENTIFIED WITH sha256_password BY 'pw' GRANTS (SELECT ON t1)",
        database="db1",
    )

    assert_grants_on_all_nodes("u_create", "['SELECT ON db1.t1']")

    node1.query("DROP USER u_create ON CLUSTER cluster")


def test_alter_user_on_cluster_binds_initiator_database(started_cluster):
    node1.query("DROP USER IF EXISTS u_alter ON CLUSTER cluster")

    # A first method without a grants clause; then add a second method carrying a bare-table grant from `db1`.
    node1.query("CREATE USER u_alter ON CLUSTER cluster IDENTIFIED WITH sha256_password BY 'pw1'")
    node1.query(
        "ALTER USER u_alter ON CLUSTER cluster ADD IDENTIFIED WITH sha256_password BY 'pw2' GRANTS (SELECT ON t1)",
        database="db1",
    )

    # The first method has no clause (empty string); the second must be bound to `db1.t1` on every node.
    assert_grants_on_all_nodes("u_alter", "['','SELECT ON db1.t1']")

    node1.query("DROP USER u_alter ON CLUSTER cluster")


def test_interserver_secret_does_not_apply_authentication_method_grants(started_cluster):
    node1.query("DROP USER IF EXISTS u_interserver ON CLUSTER cluster")
    node1.query(
        "CREATE USER u_interserver ON CLUSTER cluster "
        "IDENTIFIED WITH sha256_password BY 'full_password', "
        "sha256_password BY 'limited_password' GRANTS (SELECT ON system.users)"
    )
    node1.query("GRANT SELECT ON *.* TO u_interserver ON CLUSTER cluster")
    # The `cluster` table function reads from a remote source, which is a separate privilege from
    # `SELECT`: without it the query is denied on the initiator before the interserver hop is made.
    node1.query("GRANT READ ON REMOTE TO u_interserver ON CLUSTER cluster")

    # `cluster` is a single shard with two replicas, so `clusterAllReplicas` is what actually makes the
    # interserver hop to the second node: one row comes from the initiator, the other from the remote
    # node, which re-authenticates the user with the interserver secret. That node must not apply the
    # `GRANTS` clause of the *other* authentication method (the query would then be denied there,
    # because `system.one` is not listed in it).
    assert node1.query(
        "SELECT count() FROM clusterAllReplicas('cluster', system.one)",
        user="u_interserver",
        password="full_password",
    ) == "2\n"

    node1.query("DROP USER u_interserver ON CLUSTER cluster")


def set_dictionaries_use_sql_security(value):
    flag = "<dictionaries_without_credentials_use_sql_security>{}</dictionaries_without_credentials_use_sql_security>"
    node3.replace_in_config(
        "/etc/clickhouse-server/config.d/initiator_user_dictionaries.xml",
        flag.format(str(not value).lower()),
        flag.format(str(value).lower()),
    )
    node3.restart_clickhouse()


def test_restore_on_cluster_dictionary_of_limited_session_needs_set_definer(started_cluster):
    # `node3` executes `ON CLUSTER` queries as their initiator, so its hosts restore as `u3` but without the `GRANTS`
    # clause of the credential, and they write `DEFINER = CURRENT_USER` into a dictionary that has no clause.
    backup = f"Disk('backups', 'd3_dict_{uuid.uuid4().hex}')"
    restore = "RESTORE DICTIONARY d3.dict AS d3.{} ON CLUSTER node3_cluster FROM " + backup
    settings = {"distributed_ddl_entry_format_version": 8}
    try:
        node3.query("CREATE DATABASE d3")
        node3.query("CREATE TABLE d3.secret (id UInt64, v String) ENGINE = MergeTree ORDER BY id")
        node3.query("INSERT INTO d3.secret VALUES (1, 'hidden')")
        # With the setting disabled, no clause is written into the dictionary.
        node3.query(
            "CREATE DICTIONARY d3.dict (id UInt64, v String) PRIMARY KEY id "
            "SOURCE(CLICKHOUSE(TABLE 'secret' DB 'd3')) LAYOUT(FLAT()) LIFETIME(0)"
        )
        assert "SQL SECURITY" not in node3.query("SHOW CREATE DICTIONARY d3.dict")
        node3.query(f"BACKUP DICTIONARY d3.dict TO {backup}")
        set_dictionaries_use_sql_security(True)

        node3.query(
            "CREATE USER u3 IDENTIFIED WITH plaintext_password BY 'full', "
            "plaintext_password BY 'token' GRANTS (CREATE DICTIONARY ON d3.*, dictGet ON d3.*, CLUSTER ON *.*, READ ON DISK)"
        )
        node3.query("GRANT CREATE DICTIONARY, dictGet, SELECT ON d3.* TO u3")
        node3.query("GRANT CLUSTER ON *.*, READ ON DISK TO u3")

        error = node3.query_and_get_error(
            restore.format("dict_token"), user="u3", password="token", settings=settings
        )
        assert "SET DEFINER" in error
        assert node3.query("EXISTS DICTIONARY d3.dict_token") == "0\n"

        # The unlimited credential restores it with its own user as the definer, without any grant.
        node3.query(restore.format("dict_full"), user="u3", password="full", settings=settings)
        assert "DEFINER = u3 SQL SECURITY DEFINER" in node3.query("SHOW CREATE DICTIONARY d3.dict_full")
        # An existing definer object runs with the rights of its definer for a limited session too.
        assert (
            node3.query("SELECT dictGet('d3.dict_full', 'v', toUInt64(1))", user="u3", password="token")
            == "hidden\n"
        )
    finally:
        node3.query("DROP DICTIONARY IF EXISTS d3.dict_full SYNC")
        node3.query("DROP DICTIONARY IF EXISTS d3.dict_token SYNC")
        node3.query("DROP USER IF EXISTS u3")
        node3.query("DROP DATABASE IF EXISTS d3 SYNC")
        set_dictionaries_use_sql_security(False)
