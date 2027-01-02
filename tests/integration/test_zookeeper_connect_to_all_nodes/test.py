import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

# keeper1, keeper2, keeper3 form cluster A; node_b is a single node cluster B and a client of both.
keeper1 = cluster.add_instance("keeper1", main_configs=["configs/keeper1.xml"])
keeper2 = cluster.add_instance("keeper2", main_configs=["configs/keeper2.xml"])
keeper3 = cluster.add_instance("keeper3", main_configs=["configs/keeper3.xml"])
node_b = cluster.add_instance("node_b", main_configs=["configs/node_b.xml"])
node = cluster.add_instance(
    "node", main_configs=["configs/zookeeper.xml", "configs/placement.xml"]
)

CLUSTER_A = ["keeper1", "keeper2", "keeper3"]
CHECK_QUERY = "SELECT count() FROM system.zookeeper WHERE path = '/'"
# A refusal is a connection loss: one try, so that the query reports it instead of retrying.
CHECK_QUERY_ONCE = CHECK_QUERY + " SETTINGS insert_keeper_max_retries = 0"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        keeper_utils.wait_nodes(cluster, [keeper1, keeper2, keeper3, node_b])
        yield cluster
    finally:
        cluster.shutdown()


def set_zookeeper_config(
    hosts,
    load_balancing="in_order",
    zones=None,
    reload=True,
    section="zookeeper",
    **settings,
):
    """Every config but one uses `in_order` with keeper1 first, so only a metric of the policy can choose another node.
    `connect_to_all_nodes` is on by default, so it is written only when a test passes it.
    The default wait is long: with every node up, a round ends as soon as all of them answered.
    `reload=False` only writes the config."""
    zones = zones or {}
    nodes = "".join(
        f"<node><host>{host}</host><port>9181</port>"
        f"<availability_zone>{zones.get(host, '')}</availability_zone></node>"
        for host in hosts
    )
    settings = {"connect_to_all_nodes_wait_ms": 10000, **settings}
    extra = "".join(f"<{key}>{value}</{key}>" for key, value in settings.items())
    node.replace_config(
        "/etc/clickhouse-server/config.d/zookeeper.xml",
        f"<clickhouse><{section}>{nodes}"
        f"<zookeeper_load_balancing>{load_balancing}</zookeeper_load_balancing>"
        f"{extra}"
        f"</{section}></clickhouse>",
    )
    if not reload:
        return
    node.query("SYSTEM RELOAD CONFIG")
    # The next query starts a new session and chooses a node again, even if the config did not change.
    node.query("SYSTEM RECONNECT ZOOKEEPER")


def connected_host():
    node.query(CHECK_QUERY)
    return node.query(
        "SELECT host FROM system.zookeeper_connection WHERE name = 'default'"
    ).strip()


def assert_error_with_retry(instance, query, message, retries=60):
    error = ""
    for _ in range(retries):
        error = instance.query_and_get_error(query)
        if message in error:
            return
        time.sleep(0.5)
    assert message in error


def create_znodes(keeper_name, count):
    client = keeper_utils.get_fake_zk(cluster, keeper_name)
    try:
        prefix = f"/znode_{uuid.uuid4().hex}"
        for result in [client.create_async(f"{prefix}_{i}", b"") for i in range(count)]:
            result.get()
    finally:
        client.stop()
        client.close()


def cluster_a_zxid():
    zxids = []
    for keeper in [keeper1, keeper2, keeper3]:
        for line in keeper_utils.send_4lw_cmd(cluster, keeper, "srvr").splitlines():
            if line.startswith("Zxid:"):
                zxids.append(int(line.split(":", 1)[1].strip(), 16))
    return max(zxids)


def test_different_clusters():
    # node_b may have connected to cluster A at startup, before its own Keeper listened. Its renewal carries cluster A's zxid,
    # which node_b's Keeper refuses unless its own zxid is ahead.
    create_znodes("node_b", cluster_a_zxid() + 1000)
    node_b.query("SYSTEM RECONNECT ZOOKEEPER")
    assert_error_with_retry(
        node_b, CHECK_QUERY_ONCE, "report different cluster configurations"
    )
    assert "report different cluster configurations" in node_b.query_and_get_error(
        "SELECT count() FROM system.zookeeper_connection"
    )

    set_zookeeper_config(CLUSTER_A)
    assert connected_host() == "keeper1"


def test_renewal_keeps_cluster():
    with PartitionManager() as pm:
        pm.partition_instances(node, node_b)
        set_zookeeper_config(CLUSTER_A + ["node_b"], connect_to_all_nodes_wait_ms=1000)
        assert connected_host() in CLUSTER_A

        # A Keeper refuses a session that has seen a newer zxid than its own, so the zxid of node_b has to be ahead.
        last_zxid_seen = int(
            node.query(
                "SELECT last_zxid_seen FROM system.zookeeper_connection WHERE name = 'default'"
            )
        )
        create_znodes("node_b", last_zxid_seen + 1000)

        pm.heal_all()
        for keeper in [keeper1, keeper2, keeper3]:
            pm.partition_instances(node, keeper)
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert_error_with_retry(
            node, CHECK_QUERY_ONCE, "shares no server with the cluster of the previous session"
        )

        # A reload replaces the client, which keeps to the cluster: the set of nodes did not change. The first one reorders the
        # nodes and changes a setting, the second one only renames the section to its alias.
        # A reload fails on the refusal, unless it found a connection attempt in flight and deferred it.
        for section in ["zookeeper", "keeper"]:
            set_zookeeper_config(
                ["node_b"] + CLUSTER_A,
                section=section,
                connect_to_all_nodes_wait_ms=1001,
                reload=False,
            )
            node.query_and_get_answer_with_error("SYSTEM RELOAD CONFIG")
            assert_error_with_retry(
                node, CHECK_QUERY_ONCE, "shares no server with the cluster of the previous session"
            )

        pm.heal_all()
        pm.partition_instances(node, node_b)
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert connected_host() in CLUSTER_A


def test_renewal_after_connect_to_all_nodes_off():
    with PartitionManager() as pm:
        pm.partition_instances(node, node_b)
        set_zookeeper_config(CLUSTER_A + ["node_b"])
        assert connected_host() in CLUSTER_A

        last_zxid_seen = int(
            node.query(
                "SELECT last_zxid_seen FROM system.zookeeper_connection WHERE name = 'default'"
            )
        )
        create_znodes("node_b", last_zxid_seen + 1000)

        pm.heal_all()
        for keeper in [keeper1, keeper2, keeper3]:
            pm.partition_instances(node, keeper)
        set_zookeeper_config(CLUSTER_A + ["node_b"], connect_to_all_nodes=0)
        assert connected_host() == "node_b"

        # The previous session checked no cluster, so cluster B is accepted as after a restart.
        set_zookeeper_config(CLUSTER_A + ["node_b"])
        assert connected_host() == "node_b"

    set_zookeeper_config(CLUSTER_A)
    assert connected_host() == "keeper1"


def test_move_to_optimal_node_checks_all_nodes():
    with PartitionManager() as pm:
        # heal_all() heals in this order, so node_b is reachable again before keeper1, the target of the move.
        pm.partition_instances(node, node_b)
        pm.partition_instances(node, keeper1)
        # keeper1 is the optimal node of `first_or_random`, so a session elsewhere moves to it within seconds.
        set_zookeeper_config(
            CLUSTER_A + ["node_b"],
            load_balancing="first_or_random",
            fallback_session_lifetime="<min>1</min><max>2</max>",
        )
        assert connected_host() in ["keeper2", "keeper3"]

        last_zxid_seen = int(
            node.query(
                "SELECT last_zxid_seen FROM system.zookeeper_connection WHERE name = 'default'"
            )
        )
        create_znodes("node_b", last_zxid_seen + 1000)

        # The move starts a new session, which connects to all nodes and sees cluster B too.
        pm.heal_all()
        error = ""
        for _ in range(120):
            error = node.query_and_get_answer_with_error(CHECK_QUERY_ONCE)[1]
            if "report different cluster configurations" in error:
                break
            time.sleep(0.5)
        assert "report different cluster configurations" in error


@pytest.mark.parametrize("policy", ["fewest_connections", "load_balancing"])
def test_move_to_any_node_of_the_local_zone(policy):
    with PartitionManager() as pm_keeper1, PartitionManager() as pm_keeper2:
        pm_keeper1.partition_instances(node, keeper1)
        pm_keeper2.partition_instances(node, keeper2)
        # keeper1 and keeper2 are in the zone of `node`, keeper1 ranks first among them and stays unreachable.
        set_zookeeper_config(
            CLUSTER_A,
            zones={"keeper1": "az-keeper2", "keeper2": "az-keeper2"},
            connect_to_all_nodes_policy=policy,
            prefer_local_availability_zone=1,
            fallback_session_lifetime="<min>1</min><max>2</max>",
        )
        assert connected_host() == "keeper3"

        pm_keeper2.heal_all()
        assert_eq_with_retry(
            node,
            "SELECT host FROM system.zookeeper_connection WHERE name = 'default'",
            "keeper2",
            retry_count=60,
        )


def test_fewest_connections():
    clients = []
    try:
        for keeper in ["keeper1"] * 5 + ["keeper2"] * 5:
            clients.append(keeper_utils.get_fake_zk(cluster, keeper))

        set_zookeeper_config(CLUSTER_A, connect_to_all_nodes_policy="fewest_connections")
        assert connected_host() == "keeper3"

        # The availability zone is compared first: `node` is in the zone of keeper2.
        set_zookeeper_config(
            CLUSTER_A,
            connect_to_all_nodes_policy="fewest_connections",
            prefer_local_availability_zone=1,
            availability_zone_autodetect=1,
        )
        assert connected_host() == "keeper2"
    finally:
        for client in clients:
            client.stop()
            client.close()


def test_wait_and_fastest_connect():
    with PartitionManager() as pm:
        # Every packet from keeper1 is late, so connecting to it takes seconds.
        pm.add_network_delay(keeper1, 1000)

        set_zookeeper_config(
            CLUSTER_A, connection_timeout_ms=5000, connect_to_all_nodes_wait_ms=200
        )
        assert connected_host() != "keeper1"

        set_zookeeper_config(
            CLUSTER_A, connection_timeout_ms=5000, connect_to_all_nodes_wait_ms=30000
        )
        assert connected_host() == "keeper1"

        set_zookeeper_config(
            CLUSTER_A,
            connection_timeout_ms=5000,
            connect_to_all_nodes_wait_ms=30000,
            connect_to_all_nodes_policy="fastest_connect",
        )
        assert connected_host() in ["keeper2", "keeper3"]

    # The delayed heartbeats may have left keeper1 electing a leader, and then it accepts no session.
    keeper_utils.wait_nodes(cluster, [keeper1])


def test_lowest_latency():
    for keeper in [keeper1, keeper2, keeper3]:
        keeper_utils.send_4lw_cmd(cluster, keeper, "srst")

    client = keeper_utils.get_fake_zk(cluster, "keeper1")
    try:
        prefix = f"/test_lowest_latency_{uuid.uuid4().hex}"
        with PartitionManager() as pm:
            # Each write waits for a round trip of keeper1 to the leader.
            pm.add_network_delay(keeper1, 300)
            for i in range(5):
                client.create(f"{prefix}_{i}", b"")
    finally:
        client.stop()
        client.close()

    set_zookeeper_config(CLUSTER_A, connect_to_all_nodes_policy="lowest_latency")
    assert connected_host() != "keeper1"


def test_single_node():
    # One configured node goes through the same round, so its renewals are checked too.
    set_zookeeper_config(["keeper2"])
    assert connected_host() == "keeper2"
    assert node.contains_in_log("1 of 1 ZooKeeper nodes answered, chose keeper2:9181")


def test_node_lost_during_wait():
    set_zookeeper_config(CLUSTER_A)
    assert connected_host() == "keeper1"

    connected = f"Connected to ZooKeeper at {keeper1.ip_address}:9181"
    with PartitionManager() as pm, ThreadPoolExecutor(max_workers=1) as executor:
        # keeper3 is unreachable, so the round waits for its timeouts after keeper1 and keeper2 answered.
        pm.partition_instances(node, keeper3)
        set_zookeeper_config(
            CLUSTER_A,
            connection_timeout_ms=4000,
            session_timeout_ms=3000,
            connect_to_all_nodes_wait_ms=60000,
            reload=False,
        )
        count = int(node.count_in_log(connected))
        reload_config = executor.submit(node.query, "SYSTEM RELOAD CONFIG")
        deadline = time.monotonic() + 60
        while int(node.count_in_log(connected)) == count:
            assert time.monotonic() < deadline
            time.sleep(0.1)

        # keeper1 ranks first, but its session is lost before the choice.
        pm.partition_instances(node, keeper1, action="REJECT --reject-with tcp-reset")
        reload_config.result()
        assert connected_host() == "keeper2"


def test_stale_address_in_dns_cache():
    # Like a restarted container: the DNS cache of `node` keeps an old address of keeper2 until its next update.
    set_zookeeper_config(CLUSTER_A)
    assert connected_host() == "keeper1"
    node.append_hosts("keeper2", "127.0.0.1")
    try:
        assert_eq_with_retry(
            node,
            "SELECT ip_address FROM system.dns_cache WHERE hostname = 'keeper2'",
            "127.0.0.1",
            retry_count=300,
            sleep_time=0.1,
        )
    finally:
        node.exec_in_container(
            ["bash", "-c", "grep -v ' keeper2$' /etc/hosts > /tmp/hosts; cat /tmp/hosts > /etc/hosts"],
            privileged=True,
            user="root",
        )

    # Nothing listens on 9181 of `node`, so the first try fails and the next one resolves keeper2 again.
    set_zookeeper_config(["keeper2"])
    assert connected_host() == "keeper2"


def test_connect_to_all_nodes_off():
    # By default the client sees cluster B and refuses: in the reload, or in the next session if the reload deferred it.
    create_znodes("node_b", cluster_a_zxid() + 1000)
    set_zookeeper_config(CLUSTER_A + ["node_b"], reload=False)
    error = node.query_and_get_answer_with_error("SYSTEM RELOAD CONFIG")[1]
    if "report different cluster configurations" not in error:
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert_error_with_retry(
            node, CHECK_QUERY_ONCE, "report different cluster configurations"
        )

    # Off, it connects to one node at a time, as before.
    set_zookeeper_config(CLUSTER_A + ["node_b"], connect_to_all_nodes=0)
    assert connected_host() == "keeper1"
