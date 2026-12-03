import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

nodes = [
    cluster.add_instance(
        f"node{num}", main_configs=["configs/remote_servers.xml"], with_zookeeper=True
    )
    for num in range(6)
]


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def _create_tables(table_name):
    # Restart replicated sends that may have been stopped by a previous run
    for node in nodes:
        node.query("SYSTEM START REPLICATED SENDS")

    # Drop all replicas first so the ZK path is fully cleaned up
    # before recreating. If we interleave DROP and CREATE in the same loop,
    # a newly created replica will see stale replicas still in ZK and
    # fetch their old data, causing accumulation across repeated runs.
    for node in nodes:
        node.query(
            f"DROP TABLE IF EXISTS {table_name}",
            settings={"database_atomic_wait_for_drop_and_detach_synchronously": True},
        )

    for idx, node in enumerate(nodes):
        node.query(
            f"""
            CREATE TABLE {table_name} (value Int64)
            Engine=ReplicatedMergeTree('/test_parallel_replicas/shard/{table_name}', '{idx}')
            ORDER BY ()
            """
        )

    nodes[0].query(
        f"INSERT INTO {table_name} SELECT * FROM numbers(1000)",
        settings={"insert_deduplicate": 0},
    )
    nodes[0].query(f"SYSTEM SYNC REPLICA ON CLUSTER 'parallel_replicas' {table_name}")

    for idx, node in enumerate(nodes):
        node.query("SYSTEM STOP REPLICATED SENDS")
        # the same data on all nodes except for a single value
        node.query(
            f"INSERT INTO {table_name} VALUES ({idx})",
            settings={"insert_deduplicate": 0},
        )


# check that we use the state of data parts from the initiator node (for some sort of determinism of what is been read).
# currently it is implemented only when we build local plan for the initiator node (we aim to make this behavior default)
def test_initiator_snapshot_is_used_for_reading(start_cluster):
    table_name = "t"
    _create_tables(table_name)

    for idx, node in enumerate(nodes):
        expected = 499500 + idx  # sum of all integers 0..999 + idx
        assert (
            node.query(
                f"SELECT sum(value) FROM {table_name}",
                settings={
                    "allow_experimental_parallel_reading_from_replicas": 2,
                    "max_parallel_replicas": 100,
                    "cluster_for_parallel_replicas": "parallel_replicas",
                    "parallel_replicas_local_plan": True,
                    "enable_shared_storage_snapshot_in_query": False,
                },
            )
            == f"{expected}\n"
        )


# Only node0 and node1 have the hash table statistics of the filtered right side and keep the full_sorting_merge join,
# the other replicas swap it to a hash join. The read of `l` must not depend on that, and node1 must read its share.
def test_merge_join_read_mode_does_not_depend_on_replica_statistics(start_cluster):
    suffix = uuid.uuid4().hex[:8]
    l_table = f"l_{suffix}"
    r_table = f"r_{suffix}"
    query = (
        f"SELECT count() FROM {l_table} AS a LEFT JOIN "
        f"(SELECT * FROM {r_table} WHERE cityHash64(z) % 1000 = 0) AS b ON a.k = b.k"
    )
    try:
        for node in nodes:
            node.query(
                f"""
                CREATE TABLE {l_table} (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
                CREATE TABLE {r_table} (k UInt64, w UInt64, z UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
                INSERT INTO {l_table} SELECT number, number FROM numbers(500);
                INSERT INTO {l_table} SELECT number, number FROM numbers(500, 500);
                INSERT INTO {r_table} SELECT number, number, number FROM numbers(200000);
                """
            )

        for node in nodes[:2]:
            node.query(
                query,
                settings={"query_plan_join_swap_table": "false", "join_algorithm": "hash"},
            )

        for node, keeps_merge_join in [(nodes[0], True), (nodes[1], True), (nodes[2], False)]:
            plan = node.query(
                f"EXPLAIN actions = 1 {query}",
                settings={
                    "join_algorithm": "full_sorting_merge,parallel_hash",
                    "query_plan_join_swap_table": "auto",
                    "join_runtime_filter_min_probe_rows": 0,
                },
            )
            assert (
                "FullSortingMergeJoin" in plan
            ) == keeps_merge_join, "the replicas must choose different joins, otherwise this test checks nothing"

        nodes[0].query("SYSTEM ENABLE FAILPOINT slowdown_parallel_replicas_local_plan_read")

        query_id = f"mj_{suffix}"
        assert (
            nodes[0].query(
                query,
                query_id=query_id,
                settings={
                    "enable_parallel_replicas": 1,
                    "max_parallel_replicas": 6,
                    "cluster_for_parallel_replicas": "parallel_replicas",
                    "parallel_replicas_for_non_replicated_merge_tree": 1,
                    "parallel_replicas_plan_based": 0,
                    "automatic_parallel_replicas_mode": 0,
                    "parallel_replicas_mark_segment_size": 1,
                    "merge_tree_min_rows_for_concurrent_read": 1,
                    "merge_tree_min_bytes_for_concurrent_read": 1,
                    "join_algorithm": "full_sorting_merge,parallel_hash",
                    "join_runtime_filter_min_probe_rows": 0,
                    "query_plan_join_swap_table": "auto",
                },
            )
            == "1000\n"
        )

        nodes[1].query("SYSTEM FLUSH LOGS")
        assert (
            int(
                nodes[1].query(
                    "SELECT sum(ProfileEvents['ParallelReplicasReadMarks']) FROM system.query_log "
                    f"WHERE initial_query_id = '{query_id}' AND type = 'QueryFinish' AND NOT is_initial_query"
                )
            )
            > 0
        ), "node1 keeps the merge join and must still read its share of the coordinated table"
    finally:
        nodes[0].query("SYSTEM DISABLE FAILPOINT slowdown_parallel_replicas_local_plan_read")
        for node in nodes:
            node.query(f"DROP TABLE IF EXISTS {l_table} SYNC")
            node.query(f"DROP TABLE IF EXISTS {r_table} SYNC")
