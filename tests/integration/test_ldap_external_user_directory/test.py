import logging
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV

LDAP_ADMIN_BIND_DN = "cn=admin,dc=example,dc=org"
LDAP_ADMIN_PASSWORD = "clickhouse"

cluster = ClickHouseCluster(__file__)

instance1 = cluster.add_instance(
    "instance1",
    main_configs=[
        "configs/ldap_with_role_mapping.xml",
        "configs/memory_user_directory.xml",
        "configs/http_handler_with_user.xml",
        "configs/remote_servers.xml",
    ],
    user_configs=["configs/users.xml"],
    macros={"shard": 1, "replica": "instance1"},
    stay_alive=True,
    with_ldap=True,
    with_zookeeper=True,
)

instance2 = cluster.add_instance(
    "instance2",
    main_configs=["configs/ldap_no_role_mapping.xml", "configs/remote_servers.xml"],
    user_configs=["configs/users.xml"],
    macros={"shard": 1, "replica": "instance2"},
    stay_alive=True,
    with_zookeeper=True,
)


@pytest.fixture(scope="module", autouse=True)
def ldap_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def add_ldap_group(ldap_cluster, group_cn, member_cn):
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            """echo "dn: cn={group_cn},dc=example,dc=org
objectClass: top
objectClass: groupOfNames
member: cn={member_cn},ou=users,dc=example,dc=org" | \
ldapadd -H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}
    """.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
                group_cn=group_cn,
                member_cn=member_cn,
            ),
        ],
        demux=True,
    )
    logging.debug(
        f"test_ldap_external_user_directory code:{code} stdout:{stdout}, stderr:{stderr}"
    )
    assert code == 0


def delete_ldap_group(ldap_cluster, group_cn):
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            """ldapdelete -r 'cn={group_cn},dc=example,dc=org' \
-H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}
            """.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
                group_cn=group_cn,
            ),
        ],
        demux=True,
    )
    logging.debug(
        f"test_ldap_external_user_directory code:{code} stdout:{stdout}, stderr:{stderr}"
    )
    assert code == 0


# NOTE: In this test suite we have default user explicitly disabled because of `test_push_role_to_other_nodes`.
# We do it to be sure that it is not used in interserver query (this user has very permissive privileges)
# and that external roles are really passed and applied.

def test_authentication_pass():
    assert instance1.query(
        "SELECT currentUser()", user="janedoe", password="qwerty"
    ) == TSV([["janedoe"]])


def test_authentication_fail():
    # User doesn't exist.
    assert "doesnotexist: Authentication failed" in instance1.query_and_get_error(
        "SELECT currentUser()", user="doesnotexist"
    )

    # Wrong password.
    assert "janedoe: Authentication failed" in instance1.query_and_get_error(
        "SELECT currentUser()", user="janedoe", password="123"
    )


def test_role_mapping(ldap_cluster):
    instance1.query("DROP ROLE IF EXISTS role_1", user="common_user", password="qwerty")
    instance1.query("DROP ROLE IF EXISTS role_2", user="common_user", password="qwerty")
    instance1.query("DROP ROLE IF EXISTS role_3", user="common_user", password="qwerty")
    instance1.query("CREATE ROLE role_1", user="common_user", password="qwerty")
    instance1.query("CREATE ROLE role_2", user="common_user", password="qwerty")
    add_ldap_group(ldap_cluster, group_cn="clickhouse-role_1", member_cn="johndoe")
    add_ldap_group(ldap_cluster, group_cn="clickhouse-role_2", member_cn="johndoe")

    assert instance1.query(
        "select currentUser()", user="johndoe", password="qwertz"
    ) == TSV([["johndoe"]])

    assert instance1.query(
        "select role_name from system.current_roles ORDER BY role_name",
        user="johndoe",
        password="qwertz",
    ) == TSV([["role_1"], ["role_2"]])

    instance1.query("CREATE ROLE role_3", user="common_user", password="qwerty")
    add_ldap_group(ldap_cluster, group_cn="clickhouse-role_3", member_cn="johndoe")
    # Check that non-existing role in ClickHouse is ignored during role update
    # See https://github.com/ClickHouse/ClickHouse/issues/54318
    add_ldap_group(ldap_cluster, group_cn="clickhouse-role_4", member_cn="johndoe")

    assert instance1.query(
        "select role_name from system.current_roles ORDER BY role_name",
        user="johndoe",
        password="qwertz",
    ) == TSV([["role_1"], ["role_2"], ["role_3"]])

    instance1.query("DROP ROLE role_1", user="common_user", password="qwerty")
    instance1.query("DROP ROLE role_2", user="common_user", password="qwerty")
    instance1.query("DROP ROLE role_3", user="common_user", password="qwerty")

    delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_1")
    delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_2")
    delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_3")
    delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_4")


def test_push_role_to_other_nodes(ldap_cluster):
    add_ldap_group(ldap_cluster, group_cn="clickhouse-role_read", member_cn="johndoe")

    instance2.query("DROP USER IF EXISTS remote_user", user="common_user", password="qwerty")
    instance2.query("CREATE USER remote_user IDENTIFIED WITH plaintext_password BY 'qwerty'", user="common_user", password="qwerty")

    instance1.query("DROP TABLE IF EXISTS distributed_table SYNC", user="common_user", password="qwerty")
    instance1.query("DROP TABLE IF EXISTS distributed_table_view SYNC", user="common_user", password="qwerty")
    instance1.query("DROP VIEW IF EXISTS local_table_view SYNC", user="common_user", password="qwerty")
    instance2.query("DROP VIEW IF EXISTS local_table_view SYNC", user="common_user", password="qwerty")
    instance1.query("DROP TABLE IF EXISTS local_table SYNC", user="common_user", password="qwerty")
    instance2.query("DROP TABLE IF EXISTS local_table SYNC", user="common_user", password="qwerty")

    instance1.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
    instance2.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")

    # On both instances create a role and grant the SELECT privilege.
    instance1.query("CREATE ROLE role_read", user="common_user", password="qwerty")
    instance1.query("GRANT SELECT ON *.* TO role_read", user="common_user", password="qwerty")
    instance2.query("CREATE ROLE role_read", user="common_user", password="qwerty")
    instance2.query("GRANT SELECT ON *.* TO role_read", user="common_user", password="qwerty")

    # Verify that instance1 resolves johndoe correctly.
    assert instance1.query(
        "SELECT currentUser()", user="johndoe", password="qwertz"
    ) == TSV([["johndoe"]])

    # Create the underlying table on both nodes.
    instance1.query(
        "CREATE TABLE IF NOT EXISTS local_table (id UInt32) ENGINE = MergeTree() ORDER BY id", user="common_user", password="qwerty"
    )
    instance2.query(
        "CREATE TABLE IF NOT EXISTS local_table (id UInt32) ENGINE = MergeTree() ORDER BY id", user="common_user", password="qwerty"
    )

    # Insert some test data, only on remote node.
    instance2.query("INSERT INTO local_table VALUES (1), (2), (3)", user="common_user", password="qwerty")

    # Create a Distributed table on instance1 that points to local_table.
    instance1.query(
        "CREATE TABLE IF NOT EXISTS distributed_table AS local_table ENGINE = Distributed(test_ldap_cluster, default, local_table)", user="common_user", password="qwerty"
    )

    # Now, run the distributed query as johndoe.
    # The coordinator (instance1) will resolve johndoe's LDAP mapping,
    # and push the external role (role_read) to instance2.
    # Even though instance2 does not have role mapping, it shall honor the pushed role.
    result = instance1.query(
        "SELECT sum(id) FROM distributed_table", user="johndoe", password="qwertz"
    )
    assert result.strip() == "6"

    # A view without DEFINER or SQL SECURITY carries no security context of its own, so the pushed
    # role must authorize a read through it too. Every shard of the cluster needs the view.
    instance1.query(
        "CREATE VIEW IF NOT EXISTS local_table_view AS SELECT * FROM local_table", user="common_user", password="qwerty"
    )
    instance2.query(
        "CREATE VIEW IF NOT EXISTS local_table_view AS SELECT * FROM local_table", user="common_user", password="qwerty"
    )
    instance1.query(
        "CREATE TABLE IF NOT EXISTS distributed_table_view AS local_table ENGINE = Distributed(test_ldap_cluster, default, local_table_view)", user="common_user", password="qwerty"
    )
    result = instance1.query(
        "SELECT sum(id) FROM distributed_table_view", user="johndoe", password="qwertz"
    )
    assert result.strip() == "6"

    instance1.query("DROP TABLE IF EXISTS distributed_table SYNC", user="common_user", password="qwerty")
    instance1.query("DROP TABLE IF EXISTS distributed_table_view SYNC", user="common_user", password="qwerty")
    instance1.query("DROP VIEW IF EXISTS local_table_view SYNC", user="common_user", password="qwerty")
    instance2.query("DROP VIEW IF EXISTS local_table_view SYNC", user="common_user", password="qwerty")
    instance1.query("DROP TABLE IF EXISTS local_table SYNC", user="common_user", password="qwerty")
    instance2.query("DROP TABLE IF EXISTS local_table SYNC", user="common_user", password="qwerty")
    instance1.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
    delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_read")


def test_mapped_roles_survive_interserver_query(ldap_cluster):
    """
    A query forwarded with the cluster secret authenticates the initial user on the remote node
    without a password, so the remote node cannot fetch the user's LDAP groups. It must keep the
    roles mapped at the last password login instead of replacing them with only the common ones.
    """
    instance1.query("DROP TABLE IF EXISTS dist_one SYNC", user="common_user", password="qwerty")
    instance1.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
    instance2.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
    try:
        add_ldap_group(ldap_cluster, group_cn="clickhouse-role_read", member_cn="johndoe")
        instance1.query("CREATE ROLE role_read", user="common_user", password="qwerty")
        instance1.query("GRANT SELECT ON *.* TO role_read", user="common_user", password="qwerty")
        instance2.query("CREATE ROLE role_read", user="common_user", password="qwerty")

        # A password login on instance1 fetches the LDAP groups and maps role_read.
        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["role_read"]])
        assert instance1.query(
            "SELECT granted_role_name FROM system.role_grants WHERE user_name = 'johndoe'",
            user="common_user", password="qwerty",
        ) == TSV([["role_read"]])

        # Reach instance1 over the interserver protocol as johndoe: with prefer_localhost_replica = 0
        # the shard that points at instance1 itself is also queried through a connection with the
        # cluster secret, where the user is authenticated by name only.
        instance1.query(
            "CREATE TABLE dist_one AS system.one ENGINE = Distributed(test_ldap_cluster, system, one)",
            user="common_user", password="qwerty",
        )
        assert instance1.query(
            "SELECT count() FROM dist_one SETTINGS prefer_localhost_replica = 0",
            user="johndoe", password="qwertz",
        ) == TSV([["2"]])

        # The mapped role must still be granted to the stored user on instance1.
        assert instance1.query(
            "SELECT granted_role_name FROM system.role_grants WHERE user_name = 'johndoe'",
            user="common_user", password="qwerty",
        ) == TSV([["role_read"]])
    finally:
        instance1.query("DROP TABLE IF EXISTS dist_one SYNC", user="common_user", password="qwerty")
        instance1.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
        instance2.query("DROP ROLE IF EXISTS role_read", user="common_user", password="qwerty")
        delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_read")


def test_role_mapping_change_reaches_open_session(ldap_cluster):
    """
    A role dropped from the user's LDAP mapping must leave an already-open session as soon as a
    login observes the change, not only after some later unrelated change of an access entity.
    """
    instance1.query("DROP ROLE IF EXISTS role_a", user="common_user", password="qwerty")
    instance1.query("DROP ROLE IF EXISTS role_b", user="common_user", password="qwerty")
    try:
        instance1.query("CREATE ROLE role_a", user="common_user", password="qwerty")
        instance1.query("CREATE ROLE role_b", user="common_user", password="qwerty")
        add_ldap_group(ldap_cluster, group_cn="clickhouse-role_a", member_cn="johndoe")
        add_ldap_group(ldap_cluster, group_cn="clickhouse-role_b", member_cn="johndoe")

        # Open a session that maps both roles and keeps its access rights object.
        session = {"session_id": "ldap_role_mapping_change", "session_timeout": "600"}
        query = "SELECT role_name FROM system.current_roles ORDER BY role_name"
        assert instance1.http_query(query, params=session, user="johndoe", password="qwertz") == "role_a\nrole_b\n"

        delete_ldap_group(ldap_cluster, group_cn="clickhouse-role_b")
        # A separate login observes the dropped group; a fresh login maps only role_a now.
        assert instance1.query(
            query, user="johndoe", password="qwertz"
        ) == TSV([["role_a"]])

        # The earlier session must see the drop too, without any unrelated access change in between.
        assert instance1.http_query(query, params=session, user="johndoe", password="qwertz") == "role_a\n"
    finally:
        instance1.query("DROP ROLE IF EXISTS role_a", user="common_user", password="qwerty")
        instance1.query("DROP ROLE IF EXISTS role_b", user="common_user", password="qwerty")
        for group_cn in ("clickhouse-role_a", "clickhouse-role_b"):
            ldap_cluster.ldap_container.exec_run(
                ["ldapdelete", "-H", f"ldap://{ldap_cluster.ldap_host}:{ldap_cluster.ldap_port}",
                 "-D", LDAP_ADMIN_BIND_DN, "-x", "-w", LDAP_ADMIN_PASSWORD, f"cn={group_cn},dc=example,dc=org"]
            )


def test_remote_query_user_does_not_exist_locally(ldap_cluster):
    """
    Check that even if user does not exist locally, using it to execute remote queries is still possible
    """
    instance2.query("DROP USER IF EXISTS non_local", user="common_user", password="qwerty")
    instance2.query("DROP TABLE IF EXISTS test_table sync", user="common_user", password="qwerty")

    instance2.query("CREATE USER non_local", user="common_user", password="qwerty")
    instance2.query("CREATE TABLE test_table (id Int16) ENGINE=Memory", user="common_user", password="qwerty")
    instance2.query("INSERT INTO test_table VALUES (123)", user="common_user", password="qwerty")
    instance2.query("GRANT SELECT ON default.test_table TO non_local", user="common_user", password="qwerty")

    # serialize_query_plan is disabled because analysis requiers that local table exists.
    result = instance1.query(
        "SELECT * FROM remote('instance2', 'default.test_table', 'non_local') settings serialize_query_plan = 0",
        user="common_user", password="qwerty"
    )
    assert result.strip() == "123"

    instance2.query("DROP USER IF EXISTS non_local", user="common_user", password="qwerty")
    instance2.query("DROP TABLE IF EXISTS test_table SYNC", user="common_user", password="qwerty")


def add_ldap_user(ldap_cluster, user_cn, password):
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            """echo "dn: cn={user_cn},ou=users,dc=example,dc=org
objectClass: inetOrgPerson
cn: {user_cn}
sn: {user_cn}
userPassword: {password}" | \
ldapadd -H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}
    """.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
                user_cn=user_cn,
                password=password,
            ),
        ],
        demux=True,
    )
    logging.debug(
        f"test_ldap_external_user_directory code:{code} stdout:{stdout}, stderr:{stderr}"
    )
    assert code == 0


def delete_ldap_user(ldap_cluster, user_cn):
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            """ldapdelete 'cn={user_cn},ou=users,dc=example,dc=org' \
-H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}
            """.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
                user_cn=user_cn,
            ),
        ],
        demux=True,
    )
    logging.debug(
        f"test_ldap_external_user_directory code:{code} stdout:{stdout}, stderr:{stderr}"
    )
    assert code == 0


def user_storages(name):
    return instance1.query(
        f"SELECT storage FROM system.users WHERE name = '{name}' ORDER BY storage",
        user="common_user",
        password="qwerty",
    ).split()


def test_same_name_user_in_other_directory(ldap_cluster):
    """
    A user authenticated by LDAP must not share its name with a user from another user directory.
    The `memory` directory follows the LDAP one, so a login by LDAP credentials would reach LDAP first
    if the user were not looked up in all directories before.
    """
    # A unique name, so that the LDAP user is not yet known to the server even if the test is retried.
    name = f"same_name_{uuid.uuid4().hex[:8]}"
    add_ldap_user(ldap_cluster, name, "ldap_password")

    try:
        instance1.query(
            f"CREATE USER {name} IDENTIFIED WITH plaintext_password BY 'local_password' IN memory",
            user="common_user",
            password="qwerty",
        )

        # The LDAP user is not known yet, so there is no conflict.
        assert instance1.query(
            "SELECT currentUser()", user=name, password="local_password"
        ) == TSV([[name]])
        assert user_storages(name) == ["memory"]

        # The LDAP directory would recognize the user, but the name is already used in the `memory` directory,
        # so only that directory authenticates the user, and LDAP does not introduce a second user with this name.
        assert f"{name}: Authentication failed" in instance1.query_and_get_error(
            "SELECT currentUser()", user=name, password="ldap_password"
        )
        assert user_storages(name) == ["memory"]

        # The local user can still log in.
        assert instance1.query(
            "SELECT currentUser()", user=name, password="local_password"
        ) == TSV([[name]])

        instance1.query(
            f"DROP USER {name} FROM memory",
            user="common_user",
            password="qwerty",
        )

        # Now the LDAP user can log in.
        assert instance1.query(
            "SELECT currentUser()", user=name, password="ldap_password"
        ) == TSV([[name]])
        assert user_storages(name) == ["ldap"]

        # A new user with the same name cannot be created in another directory, whether it is specified or not.
        for query in [
            f"CREATE USER {name}",
            f"CREATE USER {name} IN memory",
            f"CREATE USER OR REPLACE {name} IN memory",
        ]:
            assert "ACCESS_ENTITY_ALREADY_EXISTS" in instance1.query_and_get_error(
                query, user="common_user", password="qwerty"
            )
    finally:
        for storage in ["memory", "local_directory"]:
            instance1.query(
                f"DROP USER IF EXISTS {name} FROM {storage}",
                user="common_user",
                password="qwerty",
            )
        delete_ldap_user(ldap_cluster, name)


def test_same_name_user_in_other_directory_always_allow_credentials(ldap_cluster):
    """
    An HTTP handler with a configured user authenticates it with `AlwaysAllowCredentials`, which the LDAP directory
    accepts without contacting the LDAP server. If the user exists in another directory, LDAP must not introduce
    a second user with the same name.
    """
    name = "http_handler_user"
    try:
        instance1.query(
            f"CREATE USER {name} IN memory",
            user="common_user",
            password="qwerty",
        )
        for _ in range(2):
            response = instance1.http_request("handler_with_user")
            assert response.status_code == 200, response.text
            assert response.text.strip() == name
            assert user_storages(name) == ["memory"]
    finally:
        instance1.query(
            f"DROP USER IF EXISTS {name} FROM memory",
            user="common_user",
            password="qwerty",
        )
