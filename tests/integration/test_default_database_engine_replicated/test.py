import pytest
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/config_replicated_default.xml",
        "configs/table_engines_require_grant.xml",
        "configs/named_collections.xml",
    ],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 1},
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
)

node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/config_replicated_default.xml",
        "configs/default_database.xml",
        "configs/named_collections.xml",
    ],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 2},
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_default_database_engine_replicated(started_cluster):
    """Verify default_database_engine=Replicated behaviour:
    1. CREATE DATABASE without ENGINE creates a Replicated database with correct
       default params and working replication.
    2. An explicit ENGINE clause is still honoured."""

    # -- Part 1: default Replicated database creation & replication ----------

    node1.query("CREATE DATABASE test_default_replicated ON CLUSTER 'default'")

    engine = node1.query(
        "SELECT engine FROM system.databases WHERE name = 'test_default_replicated'"
    ).strip()
    assert engine == "Replicated", f"Expected Replicated engine, got {engine}"

    # Verify default params from DatabaseReplicatedSettings
    shard_name = node1.query(
        "SELECT database_shard_name FROM system.clusters WHERE cluster = 'test_default_replicated' AND host_name = 'node1'"
    ).strip()
    replica_name = node1.query(
        "SELECT database_replica_name FROM system.clusters WHERE cluster = 'test_default_replicated' AND host_name = 'node1'"
    ).strip()
    assert shard_name == "1", f"Expected shard '1', got '{shard_name}'"
    assert replica_name == "1", f"Expected replica '1', got '{replica_name}'"

    # Verify replication works
    node1.query(
        "CREATE TABLE test_default_replicated.test_table (id UInt64, value String) "
        "ENGINE = ReplicatedMergeTree ORDER BY id"
    )
    node1.query(
        "INSERT INTO test_default_replicated.test_table VALUES (1, 'hello')"
    )

    assert_eq_with_retry(
        node2,
        "SELECT id, value FROM test_default_replicated.test_table ORDER BY id",
        "1\thello\n",
    )

    node1.query("DROP DATABASE test_default_replicated ON CLUSTER 'default' SYNC")

    # -- Part 2: explicit ENGINE clause is still honoured --------------------

    node1.query("CREATE DATABASE test_explicit_atomic ENGINE = Atomic")

    engine = node1.query(
        "SELECT engine FROM system.databases WHERE name = 'test_explicit_atomic'"
    ).strip()
    assert engine == "Atomic", f"Expected Atomic engine, got {engine}"

    node1.query("DROP DATABASE test_explicit_atomic SYNC")

    # -- Part 3: predefined and default databases are not affected -----------

    # The 'default' database should remain Atomic even with the setting enabled
    default_engine = node1.query(
        "SELECT engine FROM system.databases WHERE name = 'default'"
    ).strip()
    assert default_engine == "Atomic", (
        f"Expected 'default' database to stay Atomic, got {default_engine}"
    )

    # Predefined databases (system, information_schema, INFORMATION_SCHEMA) should not be Replicated
    for db_name in ["system", "information_schema", "INFORMATION_SCHEMA"]:
        eng = node1.query(
            f"SELECT engine FROM system.databases WHERE name = '{db_name}'"
        ).strip()
        assert eng != "Replicated", (
            f"Predefined database '{db_name}' should not be Replicated, got {eng}"
        )

    # A configured default database with another name is created by the server itself on the first start, and it
    # must stay Atomic as well, otherwise the server could not start.
    assert (
        node2.query("SELECT engine FROM system.databases WHERE name = 'main'").strip()
        == "Atomic"
    )


def test_plain_create_and_legacy_values(started_cluster):
    """A plain CREATE DATABASE with an explicit UUID also gets the Replicated engine, and the obsolete Ordinary value
    keeps meaning Atomic, as it did while the setting was obsolete."""

    node1.query(
        "CREATE DATABASE test_plain_uuid UUID '10000000-0000-0000-0000-000000000099'"
    )
    assert (
        node1.query(
            "SELECT engine FROM system.databases WHERE name = 'test_plain_uuid'"
        ).strip()
        == "Replicated"
    )
    node1.query("DROP DATABASE test_plain_uuid SYNC")

    node1.query(
        "CREATE DATABASE test_legacy_ordinary",
        settings={"default_database_engine": "Ordinary"},
    )
    assert (
        node1.query(
            "SELECT engine FROM system.databases WHERE name = 'test_legacy_ordinary'"
        ).strip()
        == "Atomic"
    )
    node1.query("DROP DATABASE test_legacy_ordinary SYNC")


def test_implicit_engine_requires_grant(started_cluster):
    """With table_engines_require_grant, the implicit Replicated engine needs the same TABLE ENGINE grant as an
    explicit one, both for a local CREATE and for ON CLUSTER."""

    node1.query("DROP USER IF EXISTS restricted")
    node1.query("CREATE USER restricted")
    node1.query("GRANT CREATE DATABASE ON *.*, CLUSTER ON *.* TO restricted")

    queries = [
        "CREATE DATABASE test_grant_local UUID '10000000-0000-0000-0000-000000000100'",
        "CREATE DATABASE test_grant_cluster ON CLUSTER 'default'",
    ]
    for query in queries:
        error = node1.query_and_get_error(query, user="restricted")
        assert "ACCESS_DENIED" in error, error
        assert "Replicated" in error, error
    assert (
        node1.query(
            "SELECT count() FROM system.databases WHERE name LIKE 'test_grant_%'"
        ).strip()
        == "0"
    )

    # `GRANT TABLE ENGINE ON Replicated` names a table engine, so the database engine is granted through the wildcard.
    node1.query("GRANT TABLE ENGINE ON * TO restricted")
    for query in queries:
        node1.query(query, user="restricted")
    assert (
        node1.query(
            "SELECT groupArray(engine) FROM (SELECT engine FROM system.databases WHERE name LIKE 'test_grant_%')"
        ).strip()
        == "['Replicated','Replicated']"
    )

    node1.query("DROP DATABASE test_grant_local SYNC")
    node1.query("DROP DATABASE test_grant_cluster ON CLUSTER 'default' SYNC")
    node1.query("DROP USER restricted")


def test_implicit_engine_authorizes_collection_name(started_cluster):
    """With the implicit Replicated engine, `collection_name` of an ON CLUSTER query is authorized and replayed on the
    other hosts like with an explicit `ENGINE = Replicated`."""

    node1.query("DROP USER IF EXISTS collection_user ON CLUSTER 'default'")
    node1.query("CREATE USER collection_user ON CLUSTER 'default'")
    node1.query(
        "GRANT ON CLUSTER 'default' CREATE DATABASE ON *.*, DROP DATABASE ON *.*, CLUSTER ON *.*, TABLE ENGINE ON * TO collection_user"
    )

    query = "CREATE DATABASE test_collection_implicit ON CLUSTER 'default' SETTINGS collection_name = 'db_auth'"
    error = node1.query_and_get_error(query, user="collection_user")
    assert "ACCESS_DENIED" in error, error
    assert "db_auth" in error, error

    node1.query("GRANT ON CLUSTER 'default' NAMED COLLECTION ON db_auth TO collection_user")
    node1.query(query, user="collection_user")
    for node in [node1, node2]:
        assert (
            node.query(
                "SELECT engine FROM system.databases WHERE name = 'test_collection_implicit'"
            ).strip()
            == "Replicated"
        )

    node1.query("DROP DATABASE test_collection_implicit ON CLUSTER 'default' SYNC")
    node1.query("DROP USER collection_user ON CLUSTER 'default'")
