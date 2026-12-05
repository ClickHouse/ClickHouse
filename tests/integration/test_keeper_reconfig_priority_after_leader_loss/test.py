#!/usr/bin/env python3

import time

import pytest

import helpers.keeper_utils as ku
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

cluster = ClickHouseCluster(__file__)

# ClickHouse itself uses a separate ZooKeeper, not the Keeper cluster the test reconfigures
nodes = [
    cluster.add_instance(
        f"node{i}",
        main_configs=[f"configs/keeper{i}.xml"],
        with_zookeeper=True,
    )
    for i in range(1, 4)
]


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def server_line(server_id, priority):
    return f"server.{server_id}=node{server_id}:9234;participant;{priority}"


def get_config(node):
    zk = ku.get_fake_zk(cluster, node.name, timeout=5.0)
    try:
        return zk.get("/keeper/config")[0].decode()
    finally:
        zk.stop()
        zk.close()


def wait_until(condition, timeout, message):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError(message)


def wait_for_config_line(node, line, timeout):
    config = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            config = get_config(node).split("\n")
            if line in config:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError(f"{node.name} does not show {line}, last config: {config}")


def test_priority_changes_survive_leader_loss(started_cluster):
    ku.wait_nodes(cluster, nodes)
    leader = ku.get_leader(cluster, nodes)
    followers = [node for node in nodes if node.name != leader.name]
    target = followers[0]
    target_id = int(target.name[len("node") :])

    config = get_config(leader).split("\n")
    current = [line for line in config if line.startswith(f"server.{target_id}=")]
    assert len(current) == 1, config
    old_priority = int(current[0].rsplit(";", 1)[1])
    first, second = [p for p in (5, 6, 7) if p != old_priority][:2]

    zk = ku.get_fake_zk(cluster, leader.name)
    try:
        with PartitionManager() as pm:
            for follower in followers:
                pm.partition_instances(leader, follower)

            # The isolated leader acknowledges both changes, but cannot commit them
            for priority in (first, second):
                zk.reconfig(
                    joining=server_line(target_id, priority),
                    leaving=None,
                    new_members=None,
                )

            # Leadership moves before the partition heals, so the new leader never saw the changes
            wait_until(
                lambda: any(ku.is_leader(cluster, node) for node in followers),
                60,
                "No new leader was elected while the old leader was isolated",
            )
    finally:
        zk.stop()
        zk.close()

    for node in nodes:
        wait_for_config_line(node, server_line(target_id, second), 90)
