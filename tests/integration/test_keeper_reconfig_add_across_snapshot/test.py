#!/usr/bin/env python3
"""
A ZooKeeper `reconfig` that adds a server through a follower must still add it after
that follower caught up from a snapshot.
"""

import os
import time

import pytest

import helpers.keeper_utils as ku
from helpers.cluster import ClickHouseCluster, ClickHouseInstance

cluster = ClickHouseCluster(__file__)
CONFIG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "configs")

node1 = cluster.add_instance(
    "node1", main_configs=["configs/keeper1.xml"], stay_alive=True
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/keeper2.xml"], stay_alive=True
)
node3 = cluster.add_instance(
    "node3", main_configs=["configs/keeper3.xml"], stay_alive=True
)
node4 = cluster.add_instance("node4", stay_alive=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        node4.stop_clickhouse()
        node4.copy_file_to_container(
            os.path.join(CONFIG_DIR, "keeper4.xml"),
            "/etc/clickhouse-server/config.d/keeper.xml",
        )

        yield cluster
    finally:
        cluster.shutdown()


def create_client(node: ClickHouseInstance):
    return ku.KeeperClient(
        cluster.server_bin_path, cluster.get_instance_ip(node.name), 9181
    )


def log_info(node) -> dict:
    result = {}
    for line in ku.send_4lw_cmd(cluster, node, "lgif").split("\n"):
        key, _, value = line.partition("\t")
        if value:
            result[key] = int(value)
    return result


def wait_until(condition, timeout=60):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.1)


def test_add_through_follower_survives_snapshot(started_cluster):
    for node in [node1, node2, node3]:
        ku.wait_until_connected(cluster, node)

    zk1 = create_client(node1)
    zk2 = create_client(node2)
    try:
        # node4 is stopped, so the join that node2 starts fails and has to be retried
        zk2.reconfig(joining="server.4=node4:9234", leaving=None, new_members=None)
        zk2.stop()
        # "pushed", then the first attempt
        wait_until(
            lambda: int(node2.count_in_log("Processing config update (Add server 4)"))
            >= 2
        )

        committed = log_info(node2)["last_committed_log_idx"]
        with cluster.pause_container("node2"):
            for i in range(300):
                zk1.create(f"/probe_{i}", "somedata")
            # node2 can catch up only from a snapshot
            wait_until(lambda: log_info(node1)["first_log_idx"] > committed + 1)

        target = log_info(node1)["last_committed_log_idx"]
        wait_until(lambda: log_info(node2)["last_committed_log_idx"] >= target)
        assert int(node2.count_in_log("Applying snapshot")) > 0

        node4.start_clickhouse()
        wait_until(lambda: "node4" in zk1.get("/keeper/config"), timeout=120)
    finally:
        zk1.stop()
        zk2.stop()
