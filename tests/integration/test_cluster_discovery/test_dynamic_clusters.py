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

    def create_cluster(path, *, acl=None, empty_root=None):
        shards = f"{path}/shards"
        replica = f"{shards}/node0"
        txn = zk.transaction()
        txn.create(path, acl=acl)
        txn.create(shards)
        txn.create(replica, member)
        expected = [path, shards, replica]
        if empty_root is not None:
            txn.create(empty_root)
            expected.append(empty_root)
        results = txn.commit()
        assert results == expected

    def assert_clusters(*paths, **retry_options):
        expected = [[path.rsplit("/", 1)[-1], "node0"] for path in sorted(paths)]
        assert_eq_with_retry(observer, query, expected, **retry_options)

    try:
        zk.add_auth("digest", "writer:fixture")
        root_acls, _ = zk.get_acls(root)
        acl = [make_acl("world", "anyone", read=True), make_acl("auth", "", all=True)]
        create_cluster(ready, acl=acl, empty_root=delayed)
        assert_clusters(ready)
        observer.wait_for_log_line("Failed to discover cluster 'test_delayed'")
        assert not zk.exists(f"{delayed}/shards")

        create_cluster(sibling)
        assert_clusters(ready, sibling, retry_count=20, sleep_time=0.2)

        zk.create(f"{delayed}/shards")
        zk.create(f"{delayed}/shards/node0", member)
        assert_clusters(ready, sibling, delayed)

        zk.set_acls(root, [make_acl("auth", "", all=True)])
        create_cluster(hidden)
        observer.wait_for_log_line(f"Failed to read discovery path '{root}', will retry:")
        assert_clusters(ready, sibling, delayed)

        zk.set_acls(root, root_acls)
        assert_clusters(ready, sibling, delayed, hidden)

        txn = zk.transaction()
        txn.delete(f"{delayed}/shards/node0")
        txn.delete(f"{delayed}/shards")
        txn.delete(delayed)
        results = txn.commit()
        assert results == [True, True, True]
        assert_clusters(ready, sibling, hidden)
        zk.create(f"{delayed}/shards/node0", member, makepath=True)
        assert_clusters(ready, sibling, delayed, hidden)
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
