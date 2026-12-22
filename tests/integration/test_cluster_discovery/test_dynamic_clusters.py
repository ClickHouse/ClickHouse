import time
import pytest
import json

from kazoo.security import make_acl

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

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
    root = "/clickhouse/discovery"
    ready = f"{root}/test_ready"
    delayed = f"{root}/test_delayed"
    sibling = f"{root}/test_sibling"
    hidden = f"{root}/test_hidden"
    member = b'{"version":1,"address":"node0:9000","shard_id":1}'
    root_acls = None

    query = (
        "SELECT cluster, host_name FROM system.clusters "
        "WHERE cluster IN ('test_ready', 'test_delayed', 'test_sibling', 'test_hidden') ORDER BY cluster"
    )

    try:
        # Publish a read-only cluster and an unfinished sibling in one batch.
        zk.add_auth("digest", "writer:fixture")
        root_acls, _ = zk.get_acls(root)
        acl = [make_acl("world", "anyone", read=True), make_acl("auth", "", all=True)]
        txn = zk.transaction()
        txn.create(ready, acl=acl)
        txn.create(f"{ready}/shards")
        txn.create(f"{ready}/shards/node0", member)
        txn.create(delayed)
        results = txn.commit()
        assert results == [ready, f"{ready}/shards", f"{ready}/shards/node0", delayed]

        assert_eq_with_retry(observer, query, [["test_ready", "node0"]])
        observer.wait_for_log_line("Failed to discover cluster 'test_delayed'")
        assert not zk.exists(f"{delayed}/shards")

        # A third root child arriving before the 5-second retry deadline wakes
        # discovery early and appears at once without dropping the pending retry.
        txn = zk.transaction()
        txn.create(sibling)
        txn.create(f"{sibling}/shards")
        txn.create(f"{sibling}/shards/node0", member)
        results = txn.commit()
        assert results == [sibling, f"{sibling}/shards", f"{sibling}/shards/node0"]
        assert_eq_with_retry(
            observer,
            query,
            [["test_ready", "node0"], ["test_sibling", "node0"]],
            retry_count=20,
            sleep_time=0.2,
        )

        # Completing the subtree does not change the discovery root's children.
        zk.create(f"{delayed}/shards")
        zk.create(f"{delayed}/shards/node0", member)
        three = [
            ["test_delayed", "node0"],
            ["test_ready", "node0"],
            ["test_sibling", "node0"],
        ]
        assert_eq_with_retry(observer, query, three)

        # An unreadable root keeps its existing clusters and rescans after 5 seconds.
        zk.set_acls(root, [make_acl("auth", "", all=True)])
        txn = zk.transaction()
        txn.create(hidden)
        txn.create(f"{hidden}/shards")
        txn.create(f"{hidden}/shards/node0", member)
        results = txn.commit()
        assert results == [hidden, f"{hidden}/shards", f"{hidden}/shards/node0"]
        observer.wait_for_log_line(f"Failed to read discovery path '{root}', will retry:")
        assert_eq_with_retry(observer, query, three)

        zk.set_acls(root, root_acls)
        all_four = [
            ["test_delayed", "node0"],
            ["test_hidden", "node0"],
            ["test_ready", "node0"],
            ["test_sibling", "node0"],
        ]
        assert_eq_with_retry(observer, query, all_four)

        # Remove the entire subtree in one transaction, then reuse its name.
        txn = zk.transaction()
        txn.delete(f"{delayed}/shards/node0")
        txn.delete(f"{delayed}/shards")
        txn.delete(delayed)
        results = txn.commit()
        assert results == [True, True, True]
        without_delayed = [
            ["test_hidden", "node0"],
            ["test_ready", "node0"],
            ["test_sibling", "node0"],
        ]
        assert_eq_with_retry(observer, query, without_delayed)
        zk.create(f"{delayed}/shards/node0", member, makepath=True)
        assert_eq_with_retry(observer, query, all_four)
    finally:
        if root_acls is not None:
            zk.set_acls(root, root_acls)
        for path in (ready, delayed, sibling, hidden):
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
