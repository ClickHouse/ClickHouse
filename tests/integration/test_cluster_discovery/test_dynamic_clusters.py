import time
import pytest
import json

from kazoo.security import OPEN_ACL_UNSAFE, make_acl

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

cluster = ClickHouseCluster(__file__)

shard_configs = {
    "node0": ["config/config_dynamic_cluster1.xml"],
    "node1": ["config/config_dynamic_cluster1.xml"],
    "node2": ["config/config_dynamic_cluster2.xml"],
    "node3": ["config/config_dynamic_cluster3.xml"],
    "node_observer": [],
}

nodes = {
    node_name: cluster.add_instance(
        node_name,
        main_configs=shard_config + ["config/config_dynamic_cluster_observer.xml"],
        stay_alive=True,
        with_zookeeper=True,
    )
    for node_name, shard_config in shard_configs.items()
}


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_clusters_hosts(node, expected):
    count = 30
    while True:
        # Only the discovered clusters: an instance may also carry clusters
        # from its own config, e.g. the CI logs export adds one, see
        # tests/integration/helpers/ci_logs_export.py
        resp = node.query(
            "SELECT cluster, host_name FROM system.clusters "
            "WHERE cluster LIKE 'test_auto_cluster%' ORDER BY cluster, host_name FORMAT JSONCompact"
        )
        hosts = json.loads(resp)["data"]
        if count <= 0 or len(hosts) == expected:
            break
        time.sleep(1)
        count -= 1
    return hosts


def test_dynamic_cluster_root_without_shards(start_cluster):
    # Exercise discovery at runtime, not registration during startup.
    for node in nodes.values():
        node.wait_for_log_line("ClusterDiscovery: Initialized")

    observer = nodes["node_observer"]
    zk = cluster.get_kazoo_client("zoo1")
    ready = "/clickhouse/discovery/test_ready"
    delayed = "/clickhouse/discovery/test_delayed"
    member = b'{"version":1,"address":"node0:9000","shard_id":1}'

    try:
        # Discover both roots together, but prevent creation of one shards path.
        txn = zk.transaction()
        txn.create(delayed, acl=[make_acl("world", "anyone", read=True, admin=True)])
        txn.create(ready)
        results = txn.commit()
        assert results == [delayed, ready]

        def add_member(path):
            wait_condition(lambda: zk.exists(f"{path}/shards"), bool, max_attempts=200)
            zk.create(f"{path}/shards/node0", member)

        add_member(ready)
        query = (
            "SELECT cluster, host_name FROM system.clusters "
            "WHERE cluster IN ('test_ready', 'test_delayed') ORDER BY cluster"
        )
        assert_eq_with_retry(observer, query, [["test_ready", "node0"]])

        # No late observer should be able to create shards on its first attempt.
        for node in nodes.values():
            node.wait_for_log_line("Failed to discover cluster 'test_delayed'")
        assert not zk.exists(f"{delayed}/shards")
        # Changing permissions does not trigger a children watch on the parent.
        zk.set_acls(delayed, OPEN_ACL_UNSAFE)
        add_member(delayed)
        assert_eq_with_retry(
            observer, query, [["test_delayed", "node0"], ["test_ready", "node0"]]
        )
    finally:
        for path in (ready, delayed):
            if zk.exists(path):
                zk.delete(path, recursive=True)
        zk.stop()
        zk.close()


def test_cluster_discovery_startup_and_stop(start_cluster):
    """
    Start cluster, check nodes count in system.clusters,
    then stop/start some nodes and check that it (dis)appeared in cluster.
    """

    for node in ["node0", "node1", "node2", "node3", "node_observer"]:
        nodes[node].stop_clickhouse()

    for node in ["node0", "node1", "node2", "node_observer"]:
        nodes[node].start_clickhouse()

    expect1 = [["test_auto_cluster1", "node0"], ["test_auto_cluster1", "node1"], ["test_auto_cluster2", "node2"]]
    for node in ["node0", "node1", "node2", "node_observer"]:
        clusters = get_clusters_hosts(nodes[node], 3)
        assert clusters == expect1

    # Kill cluster test_auto_cluster2
    nodes["node2"].stop_clickhouse(kill=True)

    expect2 = [["test_auto_cluster1", "node0"], ["test_auto_cluster1", "node1"]]
    for node in ["node0", "node1", "node_observer"]:
        clusters = get_clusters_hosts(nodes[node], 2)
        assert clusters == expect2

    # Kill node in cluster test_auto_cluster1
    nodes["node1"].stop_clickhouse(kill=True)

    expect3 = [["test_auto_cluster1", "node0"]]
    for node in ["node0", "node_observer"]:
        clusters = get_clusters_hosts(nodes[node], 1)
        assert clusters == expect3

    # Restore cluster test_auto_cluster2
    nodes["node2"].start_clickhouse()

    expect4 = [["test_auto_cluster1", "node0"], ["test_auto_cluster2", "node2"]]
    for node in ["node0", "node2", "node_observer"]:
        clusters = get_clusters_hosts(nodes[node], 2)
        assert clusters == expect4

    nodes["node3"].start_clickhouse()

    expect5 = [["test_auto_cluster1", "node0"], ["test_auto_cluster2", "node2"], ["test_auto_cluster3", "node3"]]
    for node in ["node0", "node2", "node3", "node_observer"]:
        clusters = get_clusters_hosts(nodes[node], 3)
        assert clusters == expect5
