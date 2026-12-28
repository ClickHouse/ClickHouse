#!/usr/bin/env python3

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance("node", with_zookeeper=True, stay_alive=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_shutdown_ends_sleep_before_commit(started_cluster):
    """The shutdown waits for the async insert flush, so its testing sleep must end there."""
    node.query(
        "CREATE TABLE t (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/t', 'r1') ORDER BY x "
        "SETTINGS sleep_before_commit_local_part_in_replicated_table_ms = 3600000"
    )
    node.query(
        "INSERT INTO t SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1)"
    )
    node.wait_for_log_line(
        "triggered sleep_before_commit_local_part_in_replicated_table_ms"
    )
    # The flush is held in the sleep, so its part is not committed yet.
    assert node.query("SELECT count() FROM t") == "0\n"

    assert node.stop_clickhouse(stop_wait_sec=60) is True

    node.start_clickhouse()
    assert node.query("SELECT count() FROM t") == "1\n"
    node.query("DROP TABLE t SYNC")
