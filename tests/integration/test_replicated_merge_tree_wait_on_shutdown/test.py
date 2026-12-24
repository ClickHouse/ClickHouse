#!/usr/bin/env python3

from multiprocessing.dummy import Pool

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["config/merge_tree_conf.xml"],
    with_zookeeper=True,
    stay_alive=True,
)

node2 = cluster.add_instance(
    "node2",
    main_configs=["config/merge_tree_conf.xml"],
    with_zookeeper=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()

        yield cluster
    finally:
        cluster.shutdown()


def test_shutdown_and_wait(start_cluster):
    # No merges are assigned on either replica: node2 has to fetch every inserted part from node1,
    # and only fetches can be left in its replication queue.
    for i, node in enumerate([node1, node2]):
        node.query(
            f"CREATE TABLE test_table (value UInt64) ENGINE=ReplicatedMergeTree('/test/table', 'r{i}') ORDER BY tuple() SETTINGS max_replicated_merges_in_queue = 0"
        )

    node1.query("INSERT INTO test_table VALUES (0)")
    node2.query("SYSTEM SYNC REPLICA test_table")

    assert node1.query("SELECT * FROM test_table") == "0\n"
    assert node2.query("SELECT * FROM test_table") == "0\n"

    def soft_shutdown(node):
        node.stop_clickhouse(kill=False, stop_wait_sec=60)

    p = Pool(50)

    def insert(value):
        node1.query(f"INSERT INTO test_table VALUES ({value})")

    # Until node2 fetches, only queries and host-side log reads: a `docker exec` can be delayed
    # by more than the 30 s node1 waits on shutdown.
    node2.query("SYSTEM STOP FETCHES test_table")
    p.map(insert, range(1, 50))

    # Start shutdown async and wait until node1 waits for its unique parts
    waiter = p.apply_async(soft_shutdown, (node1,))
    wait_condition(
        lambda: node1.contains_in_log(
            "Will wait for [0-9]* unique parts to be fetched", from_host=True
        ),
        lambda found: found,
        max_attempts=240,
        delay=0.5,
    )

    # node2 does not fetch and doesn't see any data
    assert node2.query("SELECT * FROM test_table") == "0\n"

    node2.query("SYSTEM START FETCHES test_table")

    # wait for shutdown to finish
    waiter.get()

    node2.query("SYSTEM SYNC REPLICA test_table", timeout=5)

    # check second replica has all data
    assert node2.query("SELECT sum(value) FROM test_table") == "1225\n"
    # and nothing in queue
    assert node2.query("SELECT count() FROM system.replication_queue") == "0\n"

    assert node1.contains_in_log("Successfully waited all the parts", from_host=True)
