import pytest

from helpers.cluster import ClickHouseCluster

# With `distributed_ddl_use_initial_user_and_roles` the DDL worker executes a distributed query as the user
# who issued it. `SET DEFAULT ROLE ... TO CURRENT_USER ON CLUSTER` reaches the worker with the tag replaced by
# that user's name, and must not demand `ALTER USER` there: setting one's own default roles needs no grant.
# A stateless test cannot enable a server setting, hence this test. The initiator's user is carried in the
# DDL entry only from entry format version 8.
ENTRY_VERSION = {"distributed_ddl_entry_format_version": 8}
cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup():
    yield
    node.query("DROP TABLE IF EXISTS t SYNC")
    node.query("DROP DATABASE IF EXISTS hint_tenant SYNC")
    node.query("DROP DATABASE IF EXISTS hint_vault SYNC")
    node.query("DROP USER IF EXISTS u, other ON CLUSTER cluster")
    node.query("DROP ROLE IF EXISTS r ON CLUSTER cluster")


def default_roles(user):
    return node.query(
        f"SELECT default_roles_list FROM system.users WHERE name = '{user}'"
    ).strip()


def test_current_user_needs_no_alter_user():
    node.query("CREATE ROLE r ON CLUSTER cluster")
    node.query("CREATE USER u, other ON CLUSTER cluster")
    node.query("GRANT ON CLUSTER cluster r TO u, other")
    # Enough to issue an `ON CLUSTER` query; notably not `ALTER USER`.
    node.query("GRANT ON CLUSTER cluster CLUSTER ON *.* TO u")

    node.query(
        "SET DEFAULT ROLE r TO CURRENT_USER ON CLUSTER cluster",
        user="u",
        settings=ENTRY_VERSION,
    )
    assert default_roles("u") == "['r']"

    # The relaxation is for the user's own name only: another user still needs `ALTER USER`.
    error = node.query_and_get_error(
        "SET DEFAULT ROLE r TO other ON CLUSTER cluster",
        user="u",
        settings=ENTRY_VERSION,
    )
    assert "ACCESS_DENIED" in error
    assert default_roles("other") == "[]"


def test_role_hidden_from_a_user_with_alter_user():
    node.query("CREATE ROLE r ON CLUSTER cluster")
    node.query("CREATE USER u ON CLUSTER cluster")
    # `u` may change the default roles of any user, so it does not matter that `u` cannot see `r`.
    node.query("GRANT ON CLUSTER cluster CLUSTER, ALTER USER ON *.* TO u")

    node.query(
        "SET DEFAULT ROLE ALL EXCEPT r TO u ON CLUSTER cluster",
        user="u",
        settings=ENTRY_VERSION,
    )
    assert (
        node.query("SELECT default_roles_except FROM system.users WHERE name = 'u'")
        == "['r']\n"
    )

    # Without `ALTER USER` the initiator gives the same answer for a hidden role and for a missing one.
    node.query("REVOKE ON CLUSTER cluster ALTER USER ON *.* FROM u")
    for role in ["r", "missing"]:
        error = node.query_and_get_error(
            f"SET DEFAULT ROLE ALL EXCEPT {role} TO CURRENT_USER ON CLUSTER cluster",
            user="u",
            settings=ENTRY_VERSION,
        )
        assert f"it's necessary to have the role {role} granted" in error
        assert "ACCESS_DENIED" in error


def rows():
    return node.query("SELECT count() FROM t").strip()


# The hosts run `OPTIMIZE ... ON CLUSTER` as the user, so they check `SELECT` on the compared columns themselves.
def test_hosts_check_deduplicate_columns_as_the_user():
    node.query(
        "CREATE TABLE t (sort_key UInt64, id UInt64, secret String) ENGINE = MergeTree ORDER BY sort_key"
    )
    node.query(
        "INSERT INTO t VALUES (1, 1, 'A'), (1, 1, 'B'), (1, 2, 'A'), (2, 3, 'A'), (2, 3, 'C')"
    )
    node.query("CREATE USER u")
    node.query("GRANT CLUSTER ON *.* TO u")
    node.query("GRANT SELECT(sort_key, id), OPTIMIZE ON default.t TO u")

    # The host refuses a column the user cannot read, and no row is removed.
    for query in [
        "OPTIMIZE TABLE t ON CLUSTER cluster FINAL DEDUPLICATE BY sort_key, secret",
        "OPTIMIZE TABLE t ON CLUSTER cluster FINAL DEDUPLICATE",
    ]:
        error = node.query_and_get_error(query, user="u", settings=ENTRY_VERSION)
        assert "Not enough privileges" in error
    assert rows() == "5"

    # The listed columns are enough: the whole-table `SELECT` required when the hosts do not keep the user is not.
    node.query(
        "OPTIMIZE TABLE t ON CLUSTER cluster FINAL DEDUPLICATE BY sort_key, id",
        user="u",
        settings=ENTRY_VERSION,
    )
    assert rows() == "3"


# The hosts run the query as the user, so their error for a missing table or database suggests only the names the
# user may see. A host that runs it without the user suggests none (06169_on_cluster_table_name_hints_access).
def test_hosts_filter_name_hints_as_the_user():
    node.query("CREATE DATABASE hint_tenant ENGINE = Atomic")
    node.query("CREATE DATABASE hint_vault ENGINE = Atomic")
    node.query("CREATE TABLE hint_vault.ledger (x UInt8) ENGINE = Memory")
    node.query("CREATE USER u")
    node.query("GRANT CLUSTER ON *.* TO u")
    node.query("GRANT DROP TABLE ON hint_tenant.* TO u")
    node.query("GRANT DROP TABLE ON hint_vaulq.* TO u")

    missing_table = "DROP TABLE hint_tenant.ledger ON CLUSTER cluster"
    missing_database = "DROP TABLE hint_vaulq.ledger ON CLUSTER cluster"

    # `hint_vault` is hidden from the user.
    for query, code in [
        (missing_table, "UNKNOWN_TABLE"),
        (missing_database, "UNKNOWN_DATABASE"),
    ]:
        error = node.query_and_get_error(query, user="u", settings=ENTRY_VERSION)
        assert "There was an error on" in error and code in error
        assert "hint_vault" not in error

    # Once the user may see it, the hosts suggest it.
    node.query("GRANT SHOW TABLES ON hint_vault.* TO u")
    error = node.query_and_get_error(missing_table, user="u", settings=ENTRY_VERSION)
    assert "Maybe you meant hint_vault.ledger?" in error
    error = node.query_and_get_error(missing_database, user="u", settings=ENTRY_VERSION)
    assert "Maybe you meant hint_vault?" in error
