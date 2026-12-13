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
node4 = cluster.add_instance(
    "node4",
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
    for node in [node3, node4]:
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/initiator_user_dictionaries.xml",
            flag.format(str(not value).lower()),
            flag.format(str(value).lower()),
        )
        node.restart_clickhouse()


def create_user_u3(node):
    node.query(
        "CREATE USER u3 IDENTIFIED WITH plaintext_password BY 'full', "
        "plaintext_password BY 'token' GRANTS (CREATE DICTIONARY ON d3.*, dictGet ON d3.*, CLUSTER ON *.*, READ ON DISK, "
        "CREATE NAMED COLLECTION ON *, DROP NAMED COLLECTION ON *, NAMED COLLECTION ON *)"
    )
    node.query("GRANT CREATE DICTIONARY, dictGet, SELECT ON d3.* TO u3")
    node.query("GRANT CLUSTER ON *.*, READ ON DISK TO u3")
    node.query("GRANT CREATE NAMED COLLECTION, DROP NAMED COLLECTION, NAMED COLLECTION ON * TO u3")


def test_dictionary_on_cluster_of_limited_session_needs_set_definer(started_cluster):
    # `node3` and `node4` execute `ON CLUSTER` queries as their initiator, so their hosts create and restore as `u3` but
    # without the `GRANTS` clause of the credential, and each of them writes `DEFINER = CURRENT_USER` into a dictionary
    # without the clause whose source it finds local.
    backup = f"Disk('backups', 'd3_dict_{uuid.uuid4().hex}')"
    backup_remote = f"Disk('backups', 'd3_dict_remote_{uuid.uuid4().hex}')"
    backup_nc = f"Disk('backups', 'd3_nc_{uuid.uuid4().hex}')"
    create_nc = "CREATE DICTIONARY d3.{} (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME {})) LAYOUT(FLAT()) LIFETIME(0)"
    restore = "RESTORE DICTIONARY d3.dict AS d3.{} ON CLUSTER node3_cluster FROM " + backup
    # The source is another server for `node3` and this server for `node4`.
    create_remote = (
        "CREATE DICTIONARY d3.{} {}(id UInt64, v String) PRIMARY KEY id "
        "SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 TABLE 'secret' DB 'd3')) LAYOUT(FLAT()) LIFETIME(0)"
    )
    create_on_cluster = create_remote.format("dict_c", "ON CLUSTER node34_cluster ")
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
        node3.query(create_remote.format("dict_remote", ""))
        assert "SQL SECURITY" not in node3.query("SHOW CREATE DICTIONARY d3.dict_remote")
        node3.query(f"BACKUP DICTIONARY d3.dict_remote TO {backup_remote}")
        node3.query("CREATE NAMED COLLECTION nc3_local AS host = 'localhost', port = 9000, db = 'd3', table = 'secret'")
        node3.query("CREATE NAMED COLLECTION nc3_remote AS host = 'node4', port = 9000, db = 'd3', table = 'secret'")
        node3.query(create_nc.format("dict_ncl", "nc3_local"))
        node3.query(create_nc.format("dict_ncr", "nc3_remote"))
        node3.query(f"BACKUP TABLE system.named_collections, DICTIONARY d3.dict_ncl, DICTIONARY d3.dict_ncr TO {backup_nc}")
        node3.query("DROP DICTIONARY d3.dict_ncl SYNC")
        node3.query("DROP DICTIONARY d3.dict_ncr SYNC")
        # Now `nc3_remote` exists only in the backup, and `nc3_local` names credentials only on the server.
        node3.query("DROP NAMED COLLECTION nc3_remote")
        node3.query("ALTER NAMED COLLECTION nc3_local SET user = 'default', password = ''")
        set_dictionaries_use_sql_security(True)

        create_user_u3(node3)
        node4.query("CREATE DATABASE d3")
        node4.query("CREATE TABLE d3.secret (id UInt64, v String) ENGINE = MergeTree ORDER BY id")
        node4.query("INSERT INTO d3.secret VALUES (1, 'hidden')")
        create_user_u3(node4)

        error = node3.query_and_get_error(
            restore.format("dict_token"), user="u3", password="token", settings=settings
        )
        assert "SET DEFINER" in error
        assert node3.query("EXISTS DICTIONARY d3.dict_token") == "0\n"

        # The initiator cannot tell whether a host finds the source local, so its own locality does not decide.
        error = node3.query_and_get_error(
            f"RESTORE DICTIONARY d3.dict_remote AS d3.dict_remote_token ON CLUSTER node3_cluster FROM {backup_remote}",
            user="u3",
            password="token",
            settings=settings,
        )
        assert "SET DEFINER" in error
        assert node3.query("EXISTS DICTIONARY d3.dict_remote_token") == "0\n"

        # A local `RESTORE` decides by the locality of this server: `node3` reads the source of `dict_remote` remotely, so the
        # limited session restores it without becoming its definer, but not a dictionary whose source is this server.
        node3.query(f"RESTORE DICTIONARY d3.dict_remote AS d3.dict_remote_local FROM {backup_remote}", user="u3", password="token")
        assert "SQL SECURITY" not in node3.query("SHOW CREATE DICTIONARY d3.dict_remote_local")
        error = node3.query_and_get_error(
            f"RESTORE DICTIONARY d3.dict AS d3.dict_local_token FROM {backup}", user="u3", password="token"
        )
        assert "SET DEFINER" in error
        assert node3.query("EXISTS DICTIONARY d3.dict_local_token") == "0\n"

        # `RESTORE` replaces `nc3_local` with the copy in the backup, which names no credentials, before the hosts create the
        # dictionary, so the initiator does not read the collection.
        error = node3.query_and_get_error(
            f"RESTORE TABLE system.named_collections, DICTIONARY d3.dict_ncl AS d3.dict_ncl_token ON CLUSTER node3_cluster "
            f"FROM {backup_nc} SETTINGS create_named_collection = 'replace'",
            user="u3",
            password="token",
            settings=settings,
        )
        assert "SET DEFINER" in error
        assert node3.query("EXISTS DICTIONARY d3.dict_ncl_token") == "0\n"

        # A local `RESTORE` checks a dictionary where it creates it, after it restored `nc3_remote`.
        node3.query(
            f"RESTORE TABLE system.named_collections, DICTIONARY d3.dict_ncr AS d3.dict_ncr_local FROM {backup_nc}",
            user="u3",
            password="token",
        )
        assert "SQL SECURITY" not in node3.query("SHOW CREATE DICTIONARY d3.dict_ncr_local")

        # `node4` finds the source local and would make `u3` the definer of a dictionary created by the limited session.
        error = node3.query_and_get_error(create_on_cluster, user="u3", password="token", settings=settings)
        assert "SET DEFINER" in error
        for node in [node3, node4]:
            assert node.query("EXISTS DICTIONARY d3.dict_c") == "0\n"

        # The unlimited credential creates it: `node4` makes its user the definer, `node3` reads the source remotely.
        node3.query(create_on_cluster, user="u3", password="full", settings=settings)
        assert "DEFINER = u3 SQL SECURITY DEFINER" in node4.query("SHOW CREATE DICTIONARY d3.dict_c")
        assert "SQL SECURITY" not in node3.query("SHOW CREATE DICTIONARY d3.dict_c")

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
        node3.query("DROP DICTIONARY IF EXISTS d3.dict_remote_local SYNC")
        node3.query("DROP DICTIONARY IF EXISTS d3.dict_local_token SYNC")
        for name in ["dict_ncl", "dict_ncr", "dict_ncl_token", "dict_ncr_local"]:
            node3.query(f"DROP DICTIONARY IF EXISTS d3.{name} SYNC")
        node3.query("DROP NAMED COLLECTION IF EXISTS nc3_local")
        node3.query("DROP NAMED COLLECTION IF EXISTS nc3_remote")
        for node in [node3, node4]:
            node.query("DROP DICTIONARY IF EXISTS d3.dict_c SYNC")
            node.query("DROP DICTIONARY IF EXISTS d3.dict_remote_token SYNC")
            node.query("DROP USER IF EXISTS u3")
            node.query("DROP DATABASE IF EXISTS d3 SYNC")
        set_dictionaries_use_sql_security(False)
