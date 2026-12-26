#!/usr/bin/env python3

import os
import time
from multiprocessing.dummy import Pool

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
CONFIG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "configs")

node1 = cluster.add_instance(
    "node1", main_configs=["configs/enable_keeper1.xml"], stay_alive=True
)
node2 = cluster.add_instance("node2", main_configs=[], stay_alive=True)
node3 = cluster.add_instance("node3", main_configs=[], stay_alive=True)

# Clusters with one leader each for the tests of changes queued behind a pending join.
node4 = cluster.add_instance(
    "node4",
    main_configs=[
        "configs/enable_keeper_node4.xml",
        "configs/config_reload_interval.xml",
    ],
    stay_alive=True,
)
node5 = cluster.add_instance(
    "node5", main_configs=["configs/config_reload_interval.xml"], stay_alive=True
)
node6 = cluster.add_instance(
    "node6",
    main_configs=[
        "configs/enable_keeper_node6.xml",
        "configs/config_reload_interval.xml",
    ],
    stay_alive=True,
)

NODE4_COORDINATION_SETTINGS = {"configuration_change_tries_count": 2}
NODE6_COORDINATION_SETTINGS = {"configuration_change_timeout_ms": 2000}


def get_fake_zk(node, timeout=30.0):
    return keeper_utils.get_fake_zk(cluster, node.name, timeout=timeout)


def keeper_config(server_id, servers, coordination_settings):
    """`servers` is a list of (id, hostname, port, priority)."""
    settings = "".join(f"<{k}>{v}</{k}>" for k, v in coordination_settings.items())
    raft_configuration = "".join(
        f"<server><id>{id}</id><hostname>{hostname}</hostname><port>{port}</port>"
        f"<priority>{priority}</priority></server>"
        for id, hostname, port, priority in servers
    )
    return (
        "<clickhouse><keeper_server>"
        f"<tcp_port>9181</tcp_port><server_id>{server_id}</server_id>"
        "<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>"
        "<snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>"
        "<coordination_settings><operation_timeout_ms>5000</operation_timeout_ms>"
        "<session_timeout_ms>10000</session_timeout_ms><raft_logs_level>trace</raft_logs_level>"
        f"{settings}</coordination_settings>"
        f"<raft_configuration>{raft_configuration}</raft_configuration>"
        "</keeper_server></clickhouse>"
    )


def apply_keeper_config(node, file_name, config):
    node.replace_config(f"/etc/clickhouse-server/config.d/{file_name}", config)
    node.query("SYSTEM RELOAD CONFIG")


def get_raft_config(zk):
    return zk.get("/keeper/config")[0].decode()


def wait_for_raft_config(zk, expected, timeout):
    deadline = time.monotonic() + timeout
    while expected not in (config := get_raft_config(zk)):
        if time.monotonic() > deadline:
            raise Exception(f"{expected} is not in the Raft configuration: {config}")
        time.sleep(0.5)


def raft_port_listens(node, host):
    output = node.exec_in_container(
        ["bash", "-c", f"</dev/tcp/{host}/9234 && echo open"], nothrow=True
    )
    return "open" in output.split()


def wait_raft_port_listens(node, host, timeout=120):
    deadline = time.monotonic() + timeout
    while not raft_port_listens(node, host):
        if time.monotonic() > deadline:
            raise Exception(f"Raft port of {host} does not listen")
        time.sleep(0.5)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster

    finally:
        cluster.shutdown()


def start(node):
    node.start_clickhouse()
    keeper_utils.wait_until_connected(cluster, node)


def test_nodes_add(started_cluster):
    zk_conn = None
    zk_conn2 = None
    zk_conn3 = None

    try:
        keeper_utils.wait_until_connected(cluster, node1)
        zk_conn = get_fake_zk(node1)

        for i in range(100):
            zk_conn.create("/test_two_" + str(i), b"somedata")

        p = Pool(3)
        node2.stop_clickhouse()
        node2.copy_file_to_container(
            os.path.join(CONFIG_DIR, "enable_keeper_two_nodes_2.xml"),
            "/etc/clickhouse-server/config.d/enable_keeper2.xml",
        )
        waiter = p.apply_async(start, (node2,))
        node1.copy_file_to_container(
            os.path.join(CONFIG_DIR, "enable_keeper_two_nodes_1.xml"),
            "/etc/clickhouse-server/config.d/enable_keeper1.xml",
        )
        node1.query("SYSTEM RELOAD CONFIG")
        waiter.wait()
        keeper_utils.wait_until_connected(cluster, node2)

        zk_conn2 = get_fake_zk(node2)

        for i in range(100):
            assert zk_conn2.exists("/test_two_" + str(i)) is not None

        zk_conn.stop()
        zk_conn.close()

        zk_conn = get_fake_zk(node1)

        for i in range(100):
            zk_conn.create("/test_three_" + str(i), b"somedata")

        node3.stop_clickhouse()

        node3.copy_file_to_container(
            os.path.join(CONFIG_DIR, "enable_keeper_three_nodes_3.xml"),
            "/etc/clickhouse-server/config.d/enable_keeper3.xml",
        )
        waiter = p.apply_async(start, (node3,))
        node2.copy_file_to_container(
            os.path.join(CONFIG_DIR, "enable_keeper_three_nodes_2.xml"),
            "/etc/clickhouse-server/config.d/enable_keeper2.xml",
        )
        node1.copy_file_to_container(
            os.path.join(CONFIG_DIR, "enable_keeper_three_nodes_1.xml"),
            "/etc/clickhouse-server/config.d/enable_keeper1.xml",
        )

        node1.query("SYSTEM RELOAD CONFIG")
        node2.query("SYSTEM RELOAD CONFIG")

        waiter.wait()
        keeper_utils.wait_until_connected(cluster, node3)
        zk_conn3 = get_fake_zk(node3)

        for i in range(100):
            assert zk_conn3.exists("/test_three_" + str(i)) is not None

        # configs which change endpoints of server should not be allowed
        node1.replace_in_config(
            "/etc/clickhouse-server/config.d/enable_keeper1.xml",
            "node3",
            "non_existing_node",
        )

        node1.query("SYSTEM RELOAD CONFIG")
        time.sleep(2)
        assert node1.contains_in_log(
            "Config will be ignored because a server with ID 3 is already present in the cluster"
        )
    finally:
        for zk in [zk_conn, zk_conn2, zk_conn3]:
            if zk:
                zk.stop()
                zk.close()


def test_change_waits_for_pending_join(started_cluster):
    """
    A change refused because another membership change is pending waits for it instead of
    using up `configuration_change_tries_count` (2 on node4).
    """
    keeper_utils.wait_until_connected(cluster, node4)

    # node5 finishes starting only after it joined the cluster of node4.
    node5.stop_clickhouse()
    node5.replace_config(
        "/etc/clickhouse-server/config.d/enable_keeper_node5.xml",
        keeper_config(
            2,
            [(1, "node4", 9234, 1), (2, "node5", 9234, 1)],
            NODE4_COORDINATION_SETTINGS,
        ),
    )
    node5.start_clickhouse(wait_start=False)
    wait_raft_port_listens(node4, "node5")

    # Nothing listens on node4:9235, so server 3 never joins; server 2 is queued behind its join.
    apply_keeper_config(
        node4,
        "enable_keeper_node4.xml",
        keeper_config(
            1,
            [(1, "node4", 9234, 1), (3, "node4", 9235, 1)],
            NODE4_COORDINATION_SETTINGS,
        ),
    )
    apply_keeper_config(
        node4,
        "enable_keeper_node4.xml",
        keeper_config(
            1,
            [(1, "node4", 9234, 1), (2, "node5", 9234, 1)],
            NODE4_COORDINATION_SETTINGS,
        ),
    )

    zk4 = get_fake_zk(node4)
    zk5 = None
    try:
        wait_for_raft_config(zk4, "server.2=node5:9234", timeout=60)

        keeper_utils.wait_until_connected(cluster, node5)
        zk4.create("/test_pending_join", b"somedata")
        zk5 = get_fake_zk(node5)
        zk5.sync("/test_pending_join")
        assert zk5.get("/test_pending_join")[0] == b"somedata"
    finally:
        for zk in [zk4, zk5]:
            if zk:
                zk.stop()
                zk.close()


def test_change_wait_is_limited_by_configuration_change_timeout_ms(started_cluster):
    """
    `configuration_change_timeout_ms` (2000 on node6) ends the wait for a join that never
    finishes, so the change queued behind it is applied.
    """
    # Master does not know the setting, so it is set by a restart and not in the startup config.
    node6.stop_clickhouse()
    node6.replace_config(
        "/etc/clickhouse-server/config.d/enable_keeper_node6.xml",
        keeper_config(1, [(1, "node6", 9234, 1)], NODE6_COORDINATION_SETTINGS),
    )
    node6.start_clickhouse()
    keeper_utils.wait_until_connected(cluster, node6)

    # Nothing listens on node6:9235, so server 2 never joins.
    apply_keeper_config(
        node6,
        "enable_keeper_node6.xml",
        keeper_config(
            1,
            [(1, "node6", 9234, 1), (2, "node6", 9235, 1)],
            NODE6_COORDINATION_SETTINGS,
        ),
    )
    apply_keeper_config(
        node6,
        "enable_keeper_node6.xml",
        keeper_config(1, [(1, "node6", 9234, 5)], NODE6_COORDINATION_SETTINGS),
    )

    zk6 = get_fake_zk(node6)
    try:
        wait_for_raft_config(zk6, "server.1=node6:9234;participant;5", timeout=20)
    finally:
        zk6.stop()
        zk6.close()
