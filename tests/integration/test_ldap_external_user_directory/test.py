import logging
import threading
import uuid

import pymysql
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import TSV, wait_condition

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
        "configs/mysql.xml",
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

instance3 = cluster.add_instance(
    "instance3",
    main_configs=["configs/ldap_unreachable_server.xml"],
    user_configs=["configs/users.xml", "configs/users_ldap_auth.xml"],
)

instance4 = cluster.add_instance(
    "instance4",
    main_configs=[
        "configs/ldap_with_role_mapping.xml",
        "configs/ldap_verification_cooldown.xml",
        "configs/http_handler_with_user.xml",
    ],
    user_configs=["configs/users.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def ldap_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def add_ldap_group(ldap_cluster, group_cn, member_cn):
    # `member_cn` is either a name of a user or a list of such names.
    member_cns = [member_cn] if isinstance(member_cn, str) else member_cn
    members = "\n".join(
        f"member: cn={cn},ou=users,dc=example,dc=org" for cn in member_cns
    )
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            """echo "dn: cn={group_cn},dc=example,dc=org
objectClass: top
objectClass: groupOfNames
{members}" | \
ldapadd -H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}
    """.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
                group_cn=group_cn,
                members=members,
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


def syn_sent_count(instance, port, address=None):
    # TCP sockets of `instance` in SYN_SENT to `port` (and to `address`, hex as in /proc/net/tcp, if given).
    count = 0
    for line in instance.exec_in_container(["cat", "/proc/net/tcp"]).splitlines()[1:]:
        fields = line.split()
        remote_address, remote_port = fields[2].split(":")
        if (
            fields[3] == "02"
            and remote_port == f"{port:04X}"
            and address in (None, remote_address)
        ):
            count += 1
    return count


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


def test_trusted_authentication_keeps_mapped_roles(ldap_cluster):
    """
    A secret-authenticated (interserver) query does not contact LDAP, so it must not revoke the mapped roles
    from the sessions of the same user which are already open, and it must not enable the mapped roles
    remembered from the last password login either: they can be revoked in LDAP since then.
    """
    admin = {"user": "common_user", "password": "qwerty"}
    local = "trusted_auth_local_table"
    distributed = "trusted_auth_distributed_table"
    add_ldap_group(ldap_cluster, group_cn="clickhouse-trusted_auth_role", member_cn="johndoe")
    group_exists = True
    try:
        for instance in [instance1, instance2]:
            instance.query("DROP ROLE IF EXISTS trusted_auth_role", **admin)
            # The settings of the role must not be applied when the role is not enabled.
            instance.query("CREATE ROLE trusted_auth_role SETTINGS max_result_rows = 1", **admin)
            instance.query(f"DROP TABLE IF EXISTS {local} SYNC", **admin)
            instance.query(f"CREATE TABLE {local} (id UInt32) ENGINE = MergeTree ORDER BY id", **admin)
            instance.query(f"GRANT SELECT ON default.{local} TO trusted_auth_role", **admin)
        instance1.query(f"INSERT INTO {local} VALUES (1), (2), (3)", **admin)
        instance1.query(
            f"CREATE TABLE {distributed} AS {local} ENGINE = Distributed(test_ldap_cluster, default, {local})",
            **admin,
        )
        instance1.query(f"GRANT SELECT ON default.{distributed} TO trusted_auth_role", **admin)

        def granted_roles():
            return instance1.query(
                "SELECT granted_role_name FROM system.role_grants WHERE user_name = 'johndoe' ORDER BY ALL", **admin
            ).split()

        # The first query is sent back to this node as well, where it is authenticated as `johndoe` with the cluster secret.
        # The second query runs in the same session afterwards and needs the mapped role.
        result = instance1.query(
            f"SELECT sum(id) FROM {distributed} SETTINGS prefer_localhost_replica = 0; SELECT sum(id) FROM {local};",
            user="johndoe",
            password="qwertz",
        )
        assert result.split() == ["6", "6"]
        # The user shared by all sessions of `johndoe` keeps the mapped role.
        assert granted_roles() == ["trusted_auth_role"]
        assert (
            instance1.query("SELECT getSetting('max_result_rows')", user="johndoe", password="qwertz").strip() == "1"
        )

        # A named session created by a password login keeps the mapped role.
        assert (
            instance1.http_query(
                f"SELECT sum(id) FROM {local}",
                user="johndoe",
                password="qwertz",
                params={"session_id": "trusted_auth_password_session"},
            ).strip()
            == "6"
        )

        # A named session created by the authentication which did not contact LDAP is not reused by a password login:
        # the latter must get the mapped role.
        response = instance1.http_request("handler_with_ldap_user?session_id=trusted_auth_handler_session")
        assert response.status_code != 200, response.text
        assert (
            instance1.http_query(
                f"SELECT sum(id) FROM {local}",
                user="johndoe",
                password="qwertz",
                params={"session_id": "trusted_auth_handler_session"},
            ).strip()
            == "6"
        )

        # The mapped role is revoked in LDAP, but this node remembers it from the last password login.
        delete_ldap_group(ldap_cluster, group_cn="clickhouse-trusted_auth_role")
        group_exists = False

        # The HTTP handler authenticates its configured user without contacting LDAP, like a secret-authenticated query
        # of an initiator which does not send its current roles.
        response = instance1.http_request("handler_with_ldap_user")
        assert response.status_code != 200, response.text
        assert "ACCESS_DENIED" in response.text, response.text
        # The remembered mapped role cannot be enabled explicitly either.
        response = instance1.http_request("handler_with_ldap_user?role=trusted_auth_role")
        assert response.status_code != 200, response.text
        assert "SET_NON_GRANTED_ROLE" in response.text, response.text
        # The settings of the remembered mapped role are not applied.
        response = instance1.http_request("handler_with_ldap_user_settings")
        assert response.status_code == 200, response.text
        assert response.text.strip() == "0", response.text
        # The named session created by the password login is not reused by the authentication which did not contact LDAP,
        # also after the pending access change notifications are delivered.
        for _ in range(2):
            response = instance1.http_request("handler_with_ldap_user?session_id=trusted_auth_password_session")
            assert response.status_code != 200, response.text
            assert "ACCESS_DENIED" in response.text, response.text
            instance1.query("DROP ROLE IF EXISTS trusted_auth_notification_flush_role", **admin)
            instance1.query("CREATE ROLE trusted_auth_notification_flush_role", **admin)
        assert granted_roles() == ["trusted_auth_role"]

        # The password login revokes the mapped role.
        assert "ACCESS_DENIED" in instance1.query_and_get_error(
            f"SELECT sum(id) FROM {local}", user="johndoe", password="qwertz"
        )
        assert granted_roles() == []
    finally:
        if group_exists:
            delete_ldap_group(ldap_cluster, group_cn="clickhouse-trusted_auth_role")
        instance1.query(f"DROP TABLE IF EXISTS {distributed} SYNC", **admin)
        for instance in [instance1, instance2]:
            instance.query(f"DROP TABLE IF EXISTS {local} SYNC", **admin)
            instance.query("DROP ROLE IF EXISTS trusted_auth_role", **admin)
        instance1.query("DROP ROLE IF EXISTS trusted_auth_notification_flush_role", **admin)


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


def test_login_not_blocked_by_unreachable_ldap_server(ldap_cluster):
    errors = []

    def login(user):
        errors.append(
            instance3.http_query_and_get_error(
                "SELECT 1", user=user, password="secret", timeout=120
            )
        )

    with PartitionManager() as pm:
        pm.add_rule(
            {
                "instance": instance3,
                "chain": "OUTPUT",
                "destination": "127.0.0.1",
                "destination_port": 1390,
                "protocol": "tcp",
                "action": "DROP",
            }
        )

        # Unknown users are authenticated by the `ldap` user directory, i.e. by the unreachable server.
        threads = [
            threading.Thread(target=login, args=(f"ghost{i}",)) for i in range(2)
        ]
        for thread in threads:
            thread.start()

        # Both LDAP logins are connecting at the same time.
        wait_condition(
            lambda: syn_sent_count(instance3, 1390, "0100007F"),
            lambda n: n == 2,
            max_attempts=200,
            delay=0.1,
        )

        # A local user and a user of a healthy LDAP server log in while both are still connecting.
        assert (
            instance3.http_query(
                "SELECT currentUser()",
                user="common_user",
                password="qwerty",
                timeout=60,
            )
            == "common_user\n"
        )
        assert (
            instance3.http_query(
                "SELECT currentUser()", user="janedoe", password="qwerty", timeout=60
            )
            == "janedoe\n"
        )
        assert syn_sent_count(instance3, 1390, "0100007F") == 2

    for thread in threads:
        thread.join(timeout=120)
        assert not thread.is_alive()
    assert len(errors) == 2
    for error in errors:
        assert "AUTHENTICATION_FAILED" in error


def test_concurrent_first_login_of_same_ldap_user(ldap_cluster):
    # A new name in every run, so that both logins create the user in the `ldap` user directory.
    user = f"concurrent_{uuid.uuid4().hex[:8]}"
    add_ldap_user(ldap_cluster, user, "qwerty")

    results = []

    def login():
        try:
            results.append(
                instance2.http_query(
                    "SELECT currentUser()", user=user, password="qwerty", timeout=120
                )
            )
        except Exception as e:
            results.append(str(e))

    with PartitionManager() as pm:
        pm.add_rule(
            {
                "instance": instance2,
                "chain": "OUTPUT",
                "destination_port": ldap_cluster.ldap_port,
                "protocol": "tcp",
                "action": "DROP",
            }
        )

        threads = [threading.Thread(target=login) for _ in range(2)]
        for thread in threads:
            thread.start()

        # Both logins have looked the user up and are connecting to the LDAP server.
        wait_condition(
            lambda: syn_sent_count(instance2, ldap_cluster.ldap_port),
            lambda n: n == 2,
            max_attempts=200,
            delay=0.1,
        )

    for thread in threads:
        thread.join(timeout=120)
        assert not thread.is_alive()
    assert results == [f"{user}\n"] * 2
    assert (
        instance2.query(
            f"SELECT count() FROM system.users WHERE name = '{user}'",
            user="common_user",
            password="qwerty",
        )
        == "1\n"
    )


def test_roles_of_earlier_ldap_check_do_not_overwrite_later_login(ldap_cluster):
    admin = {"user": "common_user", "password": "qwerty"}
    failpoint = "external_authenticators_pause_after_ldap_check"
    suffix = uuid.uuid4().hex[:8]
    user = f"roles_order_{suffix}"
    role = f"roles_order_role_{suffix}"
    role_grants = f"SELECT count() FROM system.role_grants WHERE user_name = '{user}'"
    add_ldap_user(ldap_cluster, user, "qwerty")
    instance1.query(f"CREATE ROLE {role}", **admin)
    add_ldap_group(ldap_cluster, group_cn=f"clickhouse-{role}", member_cn=user)
    group_exists = True
    thread = None
    results = []

    def login():
        try:
            results.append(
                instance1.http_query(
                    "SELECT currentUser()", user=user, password="qwerty", timeout=120
                )
            )
        except Exception as e:
            results.append(str(e))

    try:
        instance1.query("SELECT 1", user=user, password="qwerty")
        assert instance1.query(role_grants, **admin) == "1\n"

        # The first login has checked the credentials while the user is still in the group of the role.
        instance1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", **admin)
        thread = threading.Thread(target=login)
        thread.start()
        instance1.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60, **admin)

        delete_ldap_group(ldap_cluster, group_cn=f"clickhouse-{role}")
        group_exists = False

        # The second login checks the credentials after that and revokes the role.
        instance1.query("SELECT 1", user=user, password="qwerty")
        assert instance1.query(role_grants, **admin) == "0\n"

        instance1.query(f"SYSTEM NOTIFY FAILPOINT {failpoint}", **admin)
        thread.join(timeout=120)
        assert not thread.is_alive()
        assert results == [f"{user}\n"]
        assert instance1.query(role_grants, **admin) == "0\n"
    finally:
        instance1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", **admin)
        if thread is not None:
            thread.join(timeout=120)
        if group_exists:
            delete_ldap_group(ldap_cluster, group_cn=f"clickhouse-{role}")
        instance1.query(f"DROP ROLE IF EXISTS {role}", **admin)
        delete_ldap_user(ldap_cluster, user)


def test_always_allow_login_does_not_hide_cached_ldap_roles(ldap_cluster):
    # `instance4` caches LDAP checks, and its HTTP handler authenticates `http_handler_user`
    # with `AlwaysAllowCredentials`, which do not retrieve roles from the LDAP server.
    admin = {"user": "common_user", "password": "qwerty"}
    user = "http_handler_user"
    suffix = uuid.uuid4().hex[:8]
    # A new password in every run, so that the first login is not served from the cache of a previous run.
    password = f"password_{suffix}"
    role = f"cached_role_{suffix}"
    role_grants = f"SELECT count() FROM system.role_grants WHERE user_name = '{user}' AND granted_role_name = '{role}'"
    add_ldap_user(ldap_cluster, user, password)
    instance4.query(f"CREATE ROLE {role}", **admin)
    add_ldap_group(ldap_cluster, group_cn=f"clickhouse-{role}", member_cn=user)
    try:
        instance4.query("SELECT 1", user=user, password=password)
        assert instance4.query(role_grants, **admin) == "1\n"

        response = instance4.http_request("handler_with_user")
        assert response.status_code == 200, response.text
        assert response.text.strip() == user

        # This login gets the roles of the first one from the cache.
        instance4.query("SELECT 1", user=user, password=password)
        assert instance4.query(role_grants, **admin) == "1\n"
    finally:
        delete_ldap_group(ldap_cluster, group_cn=f"clickhouse-{role}")
        instance4.query(f"DROP ROLE IF EXISTS {role}", **admin)
        delete_ldap_user(ldap_cluster, user)


def add_ldap_group_with_escaped_name(ldap_cluster, group_cn, member_cn):
    ldif = [
        "dn: cn=" + group_cn.replace("\\", "\\\\") + ",dc=example,dc=org",
        "objectClass: top",
        "objectClass: groupOfNames",
        f"member: cn={member_cn},ou=users,dc=example,dc=org",
    ]
    # Pass the LDIF lines as arguments to avoid any processing of the backslashes by the shell.
    code, (stdout, stderr) = ldap_cluster.ldap_container.exec_run(
        [
            "sh",
            "-c",
            'printf "%s\\n" "$@" | ldapadd -H ldap://{host}:{port} -D "{admin_bind_dn}" -x -w {admin_password}'.format(
                host=ldap_cluster.ldap_host,
                port=ldap_cluster.ldap_port,
                admin_bind_dn=LDAP_ADMIN_BIND_DN,
                admin_password=LDAP_ADMIN_PASSWORD,
            ),
            "sh",
        ]
        + ldif,
        demux=True,
    )
    logging.debug(f"ldapadd code:{code} stdout:{stdout}, stderr:{stderr}")
    assert code == 0


def test_common_role_with_dot_in_name():
    # The role `ldap.common.role` is defined in `users.xml` and assigned to all LDAP users on instance2
    # with `<roles><ldap.common.role/></roles>`. Both names come from config keys with escaped dots,
    # and both must be un-escaped to match.
    assert instance2.query(
        "SELECT role_name FROM system.current_roles", user="janedoe", password="qwerty"
    ) == TSV([["ldap.common.role"]])


def test_mapped_role_with_legacy_escaped_name(ldap_cluster):
    # The role `ldap.mapped.role` is defined in `users.xml`. It used to be stored under the escaped name
    # `ldap\.mapped\.role`, so an LDAP group can still map to that legacy spelling of the name.
    group_cn = "clickhouse-ldap\\.mapped\\.role"
    add_ldap_group_with_escaped_name(ldap_cluster, group_cn, member_cn="johndoe")

    users_xml = "/etc/clickhouse-server/users.d/users.xml"
    try:
        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["ldap.mapped.role"]])

        # Change the role in `users.xml`. The notification about the change carries the real name of the role,
        # and the role must stay granted.
        instance1.replace_in_config(
            users_xml,
            "<ldap.mapped.role/>",
            "<ldap.mapped.role><grants><query>GRANT SELECT ON system.one</query></grants></ldap.mapped.role>",
        )
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        assert instance1.query(
            "SELECT count() FROM system.grants WHERE role_name = 'ldap.mapped.role'", user="common_user", password="qwerty"
        ) == "1\n"

        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["ldap.mapped.role"]])
    finally:
        instance1.replace_in_config(
            users_xml,
            "<ldap.mapped.role><grants><query>GRANT SELECT ON system.one</query></grants></ldap.mapped.role>",
            "<ldap.mapped.role/>",
        )
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        delete_ldap_group(ldap_cluster, group_cn=group_cn.replace("\\", "\\\\"))


def test_mapped_role_with_legacy_escaped_name_defined_after_login(ldap_cluster):
    # The user logs in while the role `ldap.late.role` is not defined yet, so the legacy escaped name
    # `ldap\.late\.role` mapped from LDAP cannot be resolved. When the role is added to `users.xml`
    # later, the notification about it carries the real name of the role, and the role must be granted.
    group_cn = "clickhouse-ldap\\.late\\.role"
    add_ldap_group_with_escaped_name(ldap_cluster, group_cn, member_cn="johndoe")

    users_xml = "/etc/clickhouse-server/users.d/users.xml"
    late_role = "<ldap.late.role><grants><query>GRANT SELECT ON system.one</query></grants></ldap.late.role>"
    try:
        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == ""

        instance1.replace_in_config(users_xml, "<ldap.mapped.role/>", "<ldap.mapped.role/>" + late_role)
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")

        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["ldap.late.role"]])
    finally:
        instance1.replace_in_config(users_xml, "<ldap.mapped.role/>" + late_role, "<ldap.mapped.role/>")
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        delete_ldap_group(ldap_cluster, group_cn=group_cn.replace("\\", "\\\\"))


def test_mapped_role_with_legacy_escaped_name_not_granted_after_recreation(ldap_cluster):
    # The legacy escaped name `ldap\.recreated\.role` mapped from LDAP is resolved to the role `ldap.recreated.role`
    # defined in `users.xml`. After that role is removed, a SQL role with the same real name must not be granted,
    # because the mapped name `ldap\.recreated\.role` does not resolve to it.
    group_cn = "clickhouse-ldap\\.recreated\\.role"
    add_ldap_group_with_escaped_name(ldap_cluster, group_cn, member_cn="johndoe")

    users_xml = "/etc/clickhouse-server/users.d/users.xml"
    xml_role = "<ldap.recreated.role/>"
    try:
        instance1.replace_in_config(users_xml, "<ldap.mapped.role/>", "<ldap.mapped.role/>" + xml_role)
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["ldap.recreated.role"]])

        instance1.replace_in_config(users_xml, "<ldap.mapped.role/>" + xml_role, "<ldap.mapped.role/>")
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        instance1.query("CREATE ROLE `ldap.recreated.role`", user="common_user", password="qwerty")

        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == ""
    finally:
        instance1.replace_in_config(users_xml, "<ldap.mapped.role/>" + xml_role, "<ldap.mapped.role/>")
        instance1.query("SYSTEM RELOAD USERS", user="common_user", password="qwerty")
        instance1.query("DROP ROLE IF EXISTS `ldap.recreated.role`", user="common_user", password="qwerty")
        delete_ldap_group(ldap_cluster, group_cn=group_cn.replace("\\", "\\\\"))


def test_failed_role_reconciliation_is_retried(ldap_cluster):
    # The mapped role is renamed, so the mapped name does not resolve to it anymore and the role must be revoked.
    # The first attempt to update the user fails. The change must stay pending and be reconciled
    # on the next notification, even though that notification is not about this role.
    admin = {"user": "common_user", "password": "qwerty"}
    group_cn = "clickhouse-retried_role"
    add_ldap_group(ldap_cluster, group_cn=group_cn, member_cn="johndoe")

    try:
        instance1.query("CREATE ROLE retried_role", **admin)
        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == TSV([["retried_role"]])

        instance1.query("SYSTEM ENABLE FAILPOINT ldap_access_storage_fail_role_reconciliation", **admin)
        instance1.query("ALTER ROLE retried_role RENAME TO retried_role_renamed", **admin)

        instance1.query("CREATE ROLE retried_role_unrelated", **admin)

        assert instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        ) == ""
    finally:
        instance1.query("SYSTEM DISABLE FAILPOINT ldap_access_storage_fail_role_reconciliation", **admin)
        instance1.query("DROP ROLE IF EXISTS retried_role, retried_role_renamed, retried_role_unrelated", **admin)
        delete_ldap_group(ldap_cluster, group_cn=group_cn)


def test_partially_applied_role_reconciliation_is_reverted(ldap_cluster):
    # Two users are mapped to a role which is created after they have logged in. The reconciliation of the new role
    # fails after the first user is updated, so that user already has the role while the second one does not.
    # Then the role is renamed before a successful retry: the mapped name is resolved to a role
    # neither before nor after that change, but the role granted by the failed attempt must be revoked anyway.
    admin = {"user": "common_user", "password": "qwerty"}
    failpoint = "ldap_access_storage_fail_role_reconciliation_after_first_user"
    group_cn = "clickhouse-partial_role"
    ldap_users = [("janedoe", "qwerty"), ("johndoe", "qwertz")]
    add_ldap_group(ldap_cluster, group_cn=group_cn, member_cn=[name for name, _ in ldap_users])

    def current_roles(user, password):
        return instance1.query(
            "SELECT role_name FROM system.current_roles", user=user, password=password
        )

    def granted_roles():
        return instance1.query(
            "SELECT user_name, granted_role_name FROM system.role_grants"
            " WHERE user_name IN ('janedoe', 'johndoe') ORDER BY ALL",
            **admin,
        )

    try:
        for user, password in ldap_users:
            assert current_roles(user, password) == ""

        instance1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", **admin)
        instance1.query("CREATE ROLE partial_role", **admin)

        # The users are updated in the order of their names.
        instance1.wait_for_log_line(
            "Injected failure of the reconciliation of LDAP role changes after the update of the first user"
        )
        # The users do not log in while the changes are pending: a login resolves the mapped names again,
        # so it would hide the partially applied state.
        assert granted_roles() == TSV([["janedoe", "partial_role"]])

        instance1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", **admin)
        instance1.query("ALTER ROLE partial_role RENAME TO partial_role_renamed", **admin)

        assert granted_roles() == ""
        for user, password in ldap_users:
            assert current_roles(user, password) == ""
    finally:
        instance1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", **admin)
        instance1.query("DROP ROLE IF EXISTS partial_role, partial_role_renamed", **admin)
        delete_ldap_group(ldap_cluster, group_cn=group_cn)


def test_login_during_pending_role_reconciliation_resolves_roles_again(ldap_cluster):
    # Two users are mapped to a role, and the role is renamed, so it must be revoked from both of them.
    # The reconciliation keeps failing after the first user is updated, so the second user still has the role.
    # When that user logs in again with the same LDAP groups, the mapped name must be resolved again
    # instead of keeping the outdated role until the pending changes are reconciled.
    admin = {"user": "common_user", "password": "qwerty"}
    failpoint = "ldap_access_storage_fail_role_reconciliation_after_first_user"
    group_cn = "clickhouse-stale_role"
    ldap_users = [("janedoe", "qwerty"), ("johndoe", "qwertz")]
    add_ldap_group(ldap_cluster, group_cn=group_cn, member_cn=[name for name, _ in ldap_users])

    def current_roles(user, password):
        return instance1.query(
            "SELECT role_name FROM system.current_roles", user=user, password=password
        )

    try:
        instance1.query("CREATE ROLE stale_role", **admin)
        for user, password in ldap_users:
            assert current_roles(user, password) == TSV([["stale_role"]])

        # The notification is delivered before the query returns, and the users are updated in the order of their names.
        instance1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", **admin)
        instance1.query("ALTER ROLE stale_role RENAME TO stale_role_renamed", **admin)

        for user, password in reversed(ldap_users):
            assert current_roles(user, password) == ""
    finally:
        instance1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", **admin)
        instance1.query("DROP ROLE IF EXISTS stale_role, stale_role_renamed", **admin)
        delete_ldap_group(ldap_cluster, group_cn=group_cn)


def test_role_granted_by_login_during_pending_role_reconciliation_is_revoked(ldap_cluster):
    # The mapped role is renamed and another role takes its name, while both reconciliations fail before any user
    # is updated. A login during the pending changes resolves the mapped name again and grants the replacement role.
    # Then the replacement role is renamed too, and this time the reconciliation succeeds: the mapped name is not
    # resolved to any role anymore, so the role granted by that login must be revoked.
    admin = {"user": "common_user", "password": "qwerty"}
    failpoint = "ldap_access_storage_fail_role_reconciliation"
    group_cn = "clickhouse-replaced_role"
    add_ldap_group(ldap_cluster, group_cn=group_cn, member_cn="johndoe")

    def current_roles():
        return instance1.query(
            "SELECT role_name FROM system.current_roles", user="johndoe", password="qwertz"
        )

    def granted_roles():
        return instance1.query(
            "SELECT granted_role_name FROM system.role_grants WHERE user_name = 'johndoe' ORDER BY ALL",
            **admin,
        )

    try:
        instance1.query("CREATE ROLE replaced_role", **admin)
        instance1.query("CREATE ROLE replaced_role_spare", **admin)
        assert current_roles() == TSV([["replaced_role"]])

        # The failpoint is triggered only once, so it is enabled before each of the failing changes.
        instance1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", **admin)
        instance1.query("ALTER ROLE replaced_role RENAME TO replaced_role_old", **admin)
        instance1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", **admin)
        instance1.query("ALTER ROLE replaced_role_spare RENAME TO replaced_role", **admin)
        assert granted_roles() == TSV([["replaced_role_old"]])

        # The login grants the role which has taken the mapped name.
        assert current_roles() == TSV([["replaced_role"]])
        assert granted_roles() == TSV([["replaced_role"]])

        instance1.query("ALTER ROLE replaced_role RENAME TO replaced_role_new", **admin)

        # The state is checked without a login, which would resolve the mapped name again.
        assert granted_roles() == ""
        assert current_roles() == ""
    finally:
        instance1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", **admin)
        instance1.query(
            "DROP ROLE IF EXISTS replaced_role, replaced_role_spare, replaced_role_old, replaced_role_new", **admin
        )
        delete_ldap_group(ldap_cluster, group_cn=group_cn)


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


def mysql_connect(user, password):
    return pymysql.connections.Connection(host=instance1.ip_address, user=user, password=password, port=9004)


def test_mysql_protocol(ldap_cluster):
    # A user of the LDAP user directory exists only after its first login: use a name no other test logs in with.
    ldap_user = f"mysql_user_{uuid.uuid4().hex[:8]}"
    add_ldap_user(ldap_cluster, ldap_user, "qwerty")
    users_query = f"SELECT storage FROM system.users WHERE name = '{ldap_user}'"
    assert instance1.query(users_query, user="common_user", password="qwerty") == ""

    # The first login creates the user, the second one finds it.
    for _ in range(2):
        conn = mysql_connect(ldap_user, "qwerty")
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT currentUser()")
            assert cursor.fetchall() == ((ldap_user,),)
        finally:
            conn.close()
        assert instance1.query(users_query, user="common_user", password="qwerty") == "ldap\n"

    for user, password in ((ldap_user, "wrong"), ("doesnotexist", "qwerty")):
        with pytest.raises(pymysql.err.MySQLError) as exc_info:
            mysql_connect(user, password)
        assert exc_info.value.args[0] == 516  # AUTHENTICATION_FAILED

    delete_ldap_user(ldap_cluster, ldap_user)
