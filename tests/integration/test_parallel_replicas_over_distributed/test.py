import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# `remote_servers` is per-server configuration. The n1 group and the n4 group read two different copies
# of the test_config_drift cluster, see test_config_drift_between_servers_declines_shard_scope.
nodes = [
    cluster.add_instance(
        f"n{i}",
        main_configs=[
            "configs/remote_servers.xml",
            (
                "configs/remote_servers_drift_initiator.xml"
                if i <= 3
                else "configs/remote_servers_drift_follower.xml"
            ),
        ],
        with_zookeeper=True,
    )
    for i in (1, 2, 3, 4, 5, 6)
]


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_tables(cluster, table_name):
    # create replicated tables
    for node in nodes:
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")

    if cluster == "test_single_shard_multiple_replicas":
        nodes[0].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r1') ORDER BY (key)"
        )
        nodes[1].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r2') ORDER BY (key)"
        )
        nodes[2].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r3') ORDER BY (key)"
        )
        nodes[3].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r4') ORDER BY (key)"
        )
    elif cluster == "test_multiple_shards_multiple_replicas":
        # shard 1
        nodes[0].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r1') ORDER BY (key)"
        )
        nodes[1].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r2') ORDER BY (key)"
        )
        nodes[2].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard1/{table_name}', 'r3') ORDER BY (key)"
        )
        # shard 2
        nodes[3].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard2/{table_name}', 'r1') ORDER BY (key)"
        )
        nodes[4].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard2/{table_name}', 'r2') ORDER BY (key)"
        )
        nodes[5].query(
            f"CREATE TABLE IF NOT EXISTS {table_name} (key Int64, value String) Engine=ReplicatedMergeTree('/test_parallel_replicas/shard2/{table_name}', 'r3') ORDER BY (key)"
        )
    else:
        raise Exception(f"Unexpected cluster: {cluster}")

    # create distributed table
    nodes[0].query(f"DROP TABLE IF EXISTS {table_name}_d SYNC")
    nodes[0].query(f"""
            CREATE TABLE {table_name}_d AS {table_name}
            Engine=Distributed(
                {cluster},
                currentDatabase(),
                {table_name},
                key
            )
            """)

    # populate data
    nodes[0].query(
        f"INSERT INTO {table_name}_d SELECT number, number FROM numbers(1000)",
        settings={"distributed_foreground_insert": 1},
    )
    nodes[0].query(
        f"INSERT INTO {table_name}_d SELECT number, number FROM numbers(2000)",
        settings={"distributed_foreground_insert": 1},
    )
    nodes[0].query(
        f"INSERT INTO {table_name}_d SELECT -number, -number FROM numbers(1000)",
        settings={"distributed_foreground_insert": 1},
    )
    nodes[0].query(
        f"INSERT INTO {table_name}_d SELECT -number, -number FROM numbers(2000)",
        settings={"distributed_foreground_insert": 1},
    )
    nodes[0].query(
        f"INSERT INTO {table_name}_d SELECT number, number FROM numbers(3)",
        settings={"distributed_foreground_insert": 1},
    )


@pytest.mark.parametrize(
    "cluster,max_parallel_replicas,prefer_localhost_replica",
    [
        pytest.param("test_single_shard_multiple_replicas", 2, 0),
        pytest.param("test_single_shard_multiple_replicas", 3, 0),
        pytest.param("test_single_shard_multiple_replicas", 4, 0),
        pytest.param("test_single_shard_multiple_replicas", 10, 0),
        pytest.param("test_single_shard_multiple_replicas", 2, 1),
        pytest.param("test_single_shard_multiple_replicas", 3, 1),
        pytest.param("test_single_shard_multiple_replicas", 4, 1),
        pytest.param("test_single_shard_multiple_replicas", 10, 1),
        pytest.param("test_multiple_shards_multiple_replicas", 2, 0),
        pytest.param("test_multiple_shards_multiple_replicas", 3, 0),
        pytest.param("test_multiple_shards_multiple_replicas", 4, 0),
        pytest.param("test_multiple_shards_multiple_replicas", 10, 0),
        pytest.param("test_multiple_shards_multiple_replicas", 2, 1),
        pytest.param("test_multiple_shards_multiple_replicas", 3, 1),
        pytest.param("test_multiple_shards_multiple_replicas", 4, 1),
        pytest.param("test_multiple_shards_multiple_replicas", 10, 1),
    ],
)
@pytest.mark.parametrize("plan_based", [0, 1])
def test_parallel_replicas_over_distributed(
    start_cluster, cluster, max_parallel_replicas, prefer_localhost_replica, plan_based
):
    table_name = "test_table"
    create_tables(cluster, table_name)

    node = nodes[0]
    expected_result = "6003\t-1999\t1999\t3\n"

    # sync all replicas to get consistent result
    node.query(f"SYSTEM SYNC REPLICA ON CLUSTER {cluster} {table_name}")

    # parallel replicas
    assert (
        node.query(
            f"SELECT count(), min(key), max(key), sum(key) FROM {table_name}_d",
            settings={
                "enable_parallel_replicas": 2,
                "prefer_localhost_replica": prefer_localhost_replica,
                "max_parallel_replicas": max_parallel_replicas,
                "parallel_replicas_plan_based": plan_based,
            },
        )
        == expected_result
    )

    # w/o parallel replicas
    assert (
        node.query(
            f"SELECT count(), min(key), max(key), sum(key) FROM {table_name}_d",
            settings={
                "enable_parallel_replicas": 0,
            },
        )
        == expected_result
    )


@pytest.mark.parametrize("plan_based", [0, 1])
def test_foreign_shard_scope_is_not_applied(start_cluster, plan_based):
    # A `_shard_num` shipped by the initiator of a distributed query says which shard of THAT cluster
    # the sub-query serves. The view below names a different cluster_for_parallel_replicas, where the
    # same number indexes an unrelated shard: shard 2 of test_foreign_shard_scope is the n4 group,
    # which the outer read never addresses and which holds different rows. Applying the number there
    # returned that group's data with no error at all.
    table_name = "test_foreign_scope"
    group_a = nodes[0:3]  # shard 1 of both clusters
    group_b = nodes[3:6]  # shard 2 of test_foreign_shard_scope only
    for node in nodes:
        node.query(f"DROP VIEW IF EXISTS {table_name}_v SYNC")
        node.query(f"DROP VIEW IF EXISTS {table_name}_v_no_pr SYNC")
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
        node.query(
            f"CREATE TABLE {table_name} (key Int64) Engine=MergeTree ORDER BY key"
        )

    # Distinct per-shard data is the whole oracle: the n4 group's rows must not be able to pass for the
    # n1 group's. Every replica of a shard holds that shard's rows, so which replica answers cannot
    # change the result -- only reading the wrong SHARD can.
    for node in group_a:
        node.query(f"INSERT INTO {table_name} SELECT number FROM numbers(10)")
    for node in group_b:
        node.query(f"INSERT INTO {table_name} SELECT 1000000 + number FROM numbers(10)")

    view_settings = (
        "enable_parallel_replicas = 1, max_parallel_replicas = 3, "
        "parallel_replicas_for_non_replicated_merge_tree = 1, "
        "automatic_parallel_replicas_mode = 0, "
        "cluster_for_parallel_replicas = 'test_foreign_shard_scope'"
    )
    for node in nodes:
        node.query(
            f"CREATE VIEW {table_name}_v AS SELECT key FROM {table_name} SETTINGS {view_settings}"
        )
        node.query(
            f"CREATE VIEW {table_name}_v_no_pr AS SELECT key FROM {table_name} SETTINGS enable_parallel_replicas = 0"
        )

    # prefer_localhost_replica = 0 is mandatory: a shard served by the local replica ships no
    # `_shard_num` over the wire, so with the default 1 the query never reaches the code under test.
    settings = {"prefer_localhost_replica": 0, "parallel_replicas_plan_based": plan_based}

    # Both shards of the outer cluster are the n1 group, so the answer is its sum counted twice, and the
    # control view (no parallel replicas) fixes what that is.
    expected = nodes[0].query(
        f"SELECT sum(key) FROM cluster('test_outer_two_shards_same_node', currentDatabase(), {table_name}_v_no_pr)",
        settings=settings,
    )
    assert expected.strip() == "90", expected

    assert (
        nodes[0].query(
            f"SELECT sum(key) FROM cluster('test_outer_two_shards_same_node', currentDatabase(), {table_name}_v)",
            settings=settings,
        )
        == expected
    )


@pytest.mark.parametrize("plan_based", [0, 1])
def test_foreign_shard_scope_on_collaborator(start_cluster, plan_based):
    # The same foreign scope as above, but reached over a collaborator server: parallel replicas are
    # enabled on the OUTER read as well, so each shard's server serves it as a follower, where
    # `findQueryForParallelReplicas` returns before the initiator-side foreign-scope gate while the
    # nested view still names its own `cluster_for_parallel_replicas`.
    table_name = "test_foreign_scope_repl"
    group_a = nodes[0:3]  # shard 1 of both clusters
    group_b = nodes[3:6]  # shard 2 of test_foreign_shard_scope only

    for node in nodes:
        node.query(f"DROP TABLE IF EXISTS {table_name}_d SYNC")
        node.query(f"DROP VIEW IF EXISTS {table_name}_v SYNC")
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")

    for shard, group in ((1, group_a), (2, group_b)):
        for i, node in enumerate(group):
            node.query(
                f"CREATE TABLE {table_name} (key Int64) "
                f"Engine=ReplicatedMergeTree('/test_foreign_shard_scope/shard{shard}/{table_name}', 'r{i}') ORDER BY key"
            )

    # Distinct per-shard data is the oracle: the n4 group's rows must not be able to pass for the
    # n1 group's, and every replica of a shard holds the same rows, so only reading the wrong SHARD
    # can change the values.
    group_a[0].query(f"INSERT INTO {table_name} SELECT number FROM numbers(10)")
    group_b[0].query(
        f"INSERT INTO {table_name} SELECT 1000000 + number FROM numbers(10)"
    )
    for node in nodes:
        node.query(f"SYSTEM SYNC REPLICA {table_name}")

    view_settings = (
        "enable_parallel_replicas = 1, max_parallel_replicas = 3, "
        "automatic_parallel_replicas_mode = 0, "
        "cluster_for_parallel_replicas = 'test_foreign_shard_scope'"
    )
    for node in nodes:
        node.query(
            f"CREATE VIEW {table_name}_v AS SELECT key FROM {table_name} SETTINGS {view_settings}"
        )

    # Both shards of the outer cluster are the n1 group, so the answer is that group's rows, and its
    # sum counted twice.
    nodes[0].query(
        f"CREATE TABLE {table_name}_d (key Int64) "
        f"Engine=Distributed(test_outer_two_shards_same_node, currentDatabase(), {table_name}_v, key)"
    )

    settings = {
        "enable_parallel_replicas": 2,
        "max_parallel_replicas": 3,
        "prefer_localhost_replica": 0,
        "parallel_replicas_plan_based": plan_based,
    }

    # The values catch a foreign scope applied on the follower, which would substitute shard 2 of
    # test_foreign_shard_scope -- the n4 group, whose keys all exceed 1000000.
    assert nodes[0].query(
        f"SELECT DISTINCT key FROM {table_name}_d ORDER BY key", settings=settings
    ).split() == [str(i) for i in range(10)]

    assert (
        nodes[0].query(f"SELECT sum(key) FROM {table_name}_d", settings=settings)
        == "90\n"
    )


@pytest.mark.parametrize("plan_based", [0, 1])
def test_config_drift_between_servers_declines_shard_scope(start_cluster, plan_based):
    # `remote_servers` is each server's own configuration, so while a change to it rolls out the same
    # cluster name can number the shards differently on the initiator and on a shard. The n4 group's
    # copy of test_config_drift lists the two shards in the other order: the initiator ships
    # `_shard_num = 2` to the n4 group, where shard 2 is the n1 group. Applying that number there made
    # the n4 group answer with the n1 group's rows, so the initiator saw them twice and its own rows
    # never. The shipped shard number must be declined when the two copies do not identify the same
    # numbering, and honoured on the n1 group, whose copy matches the initiator's.
    table_name = "test_config_drift"
    group_a = nodes[0:3]  # shard 1 on the initiator, shard 2 on the n4 group
    group_b = nodes[3:6]  # shard 2 on the initiator, shard 1 on the n4 group

    for node in nodes:
        node.query(f"DROP TABLE IF EXISTS {table_name}_d SYNC")
        node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")

    for shard, group in ((1, group_a), (2, group_b)):
        for i, node in enumerate(group):
            node.query(
                f"CREATE TABLE {table_name} (key Int64) "
                f"Engine=ReplicatedMergeTree('/test_config_drift/shard{shard}/{table_name}', 'r{i}') ORDER BY key"
            )

    # Distinct per-shard data is the oracle: every replica of a shard holds the same rows, so only
    # reading the wrong SHARD can change the values.
    group_a[0].query(f"INSERT INTO {table_name} SELECT number FROM numbers(10)")
    group_b[0].query(
        f"INSERT INTO {table_name} SELECT 1000000 + number FROM numbers(10)"
    )
    for node in nodes:
        node.query(f"SYSTEM SYNC REPLICA {table_name}")

    nodes[0].query(
        f"CREATE TABLE {table_name}_d (key Int64) "
        f"Engine=Distributed(test_config_drift, currentDatabase(), {table_name}, key)"
    )

    # prefer_localhost_replica = 0 is mandatory: a shard served by the local replica ships no
    # `_shard_num` over the wire, so with the default 1 the n1 group's hop never reaches the code
    # under test.
    settings = {
        "enable_parallel_replicas": 2,
        "max_parallel_replicas": 3,
        "prefer_localhost_replica": 0,
        "parallel_replicas_plan_based": plan_based,
    }

    expected = [str(i) for i in range(10)] + [str(1000000 + i) for i in range(10)]
    assert (
        nodes[0]
        .query(f"SELECT key FROM {table_name}_d ORDER BY key", settings=settings)
        .split()
        == expected
    )
    assert (
        nodes[0].query(f"SELECT sum(key) FROM {table_name}_d", settings=settings)
        == "10000090\n"
    )


@pytest.mark.parametrize("plan_based", [0, 1])
def test_parallel_replicas_over_distributed_on_replicated_database_cluster(
    start_cluster, plan_based
):
    # A `Replicated` database publishes its cluster under the database name, but assembles it from the
    # replica list in Keeper instead of reading it from `remote_servers`. Such a cluster carried no
    # name, and a distributed read ships `Cluster::getName` to the shards in
    # `cluster_for_parallel_replicas`, so the shard received an empty setting and refused to plan the
    # read at all: "Reading in parallel from replicas is enabled but cluster to execute query is not
    # provided" (CLUSTER_DOESNT_EXIST).
    database_name = "test_replicated_database_cluster"
    table_name = "test_replicated_database_cluster_table"
    group = nodes[0:3]

    for node in nodes:
        node.query(f"DROP TABLE IF EXISTS {table_name}_d SYNC")
        node.query(f"DROP DATABASE IF EXISTS {database_name} SYNC")

    for i, node in enumerate(group):
        node.query(
            f"CREATE DATABASE {database_name} "
            f"ENGINE = Replicated('/{database_name}/db', 'shard1', 'r{i}')"
        )

    group[0].query(
        f"CREATE TABLE {database_name}.{table_name} (key Int64) "
        f"ENGINE = ReplicatedMergeTree ORDER BY key"
    )
    group[0].query(
        f"INSERT INTO {database_name}.{table_name} SELECT number FROM numbers(1000)"
    )
    for node in group:
        node.query(f"SYSTEM SYNC REPLICA {database_name}.{table_name}")

    # The distributed table is kept outside the replicated database, so only the initiator has it. Its
    # cluster is the one the database publishes under its own name.
    nodes[0].query(
        f"CREATE TABLE {table_name}_d (key Int64) "
        f"Engine=Distributed({database_name}, {database_name}, {table_name}, key)"
    )

    # prefer_localhost_replica = 0 is mandatory for the same reason as in the test above: the shard has
    # to be read over the wire for the settings shipped with it to matter.
    settings = {
        "enable_parallel_replicas": 2,
        "max_parallel_replicas": 3,
        "prefer_localhost_replica": 0,
        "parallel_replicas_plan_based": plan_based,
    }
    assert (
        nodes[0].query(
            f"SELECT count(), sum(key) FROM {table_name}_d", settings=settings
        )
        == "1000\t499500\n"
    )
