#!/usr/bin/env python3

import os
import socket
import time

import pytest

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)

# Keeper and server from the current build. The `zookeeper` config contains a
# second host `keeper:9998` - a mock which responds to the four letter commands
# with values above 2^31 - 1, as on a Keeper which has committed more than
# 2^31 - 1 transactions - and a third host `keeper:9996`, which refuses
# connections unless a test starts an endpoint there that never answers or
# never completes the handshake.
keeper = cluster.add_instance(
    "keeper",
    main_configs=["configs/enable_keeper.xml", "configs/use_keeper.xml"],
    stay_alive=True,
)

# Listens on 9996 and never accepts, as a frozen Keeper: the kernel completes
# the TCP handshake, so a client connects but never gets an answer.
UNRESPONSIVE_ENDPOINT = (
    "import os, socket, time\n"
    "open('/tmp/unresponsive_4lw.pid', 'w').write(str(os.getpid()))\n"
    "s = socket.socket()\n"
    "s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n"
    "s.bind(('0.0.0.0', 9996))\n"
    "s.listen(64)\n"
    "time.sleep(3600)\n"
)

# Listens on 9996 with room for one pending connection and fills it, so the
# kernel drops every further SYN, as for a node behind a blackhole.
FULL_BACKLOG_ENDPOINT = (
    "import os, socket, time\n"
    "s = socket.socket()\n"
    "s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n"
    "s.bind(('0.0.0.0', 9996))\n"
    "s.listen(0)\n"
    "filler = socket.create_connection(('127.0.0.1', 9996))\n"
    "open('/tmp/unresponsive_4lw.pid', 'w').write(str(os.getpid()))\n"
    "time.sleep(3600)\n"
)


def wait_for_endpoint(port):
    address = (cluster.get_instance_ip("keeper"), port)
    # On a loaded host `docker exec` can take tens of seconds to start a process.
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            socket.create_connection(address, timeout=1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise Exception(f"Four letter command endpoint on port {port} did not start")


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        keeper.copy_file_to_container(
            os.path.join(SCRIPT_DIR, "mock_keeper_4lw.py"), "/mock_keeper_4lw.py"
        )
        keeper.exec_in_container(["python3", "/mock_keeper_4lw.py"], detach=True)
        wait_for_endpoint(9998)

        yield cluster
    finally:
        cluster.shutdown()


# Reads system.zookeeper_info from the leader-shape mocks of mock_keeper_4lw.py and the
# single-node Keeper, without changing the host list of `keeper`.
node = cluster.add_instance("node", main_configs=["configs/use_leader_mocks.xml"])

# Reads system.zookeeper_info from the ZooKeeper 3.6+ mocks of mock_keeper_4lw.py and the single-node Keeper.
node_decimal_metrics = cluster.add_instance(
    "node_decimal_metrics", main_configs=["configs/use_decimal_metrics_mocks.xml"]
)


def test_zookeeper_info_number_overflow(started_cluster):
    # The current version returns values above 2^31 - 1 correctly, turns
    # the -1 reported for an unknown file descriptor count into NULL, and
    # accepts 2^64 - 1 (RLIM_INFINITY, an unlimited file descriptor limit).
    assert (
        keeper.query(
            "SELECT zxid, node_count, packets_received, open_file_descriptor_count,"
            " max_file_descriptor_count, snapshot_dir_size, log_dir_size,"
            " last_log_idx, last_committed_idx"
            " FROM system.zookeeper_info WHERE port = 9998"
        )
        == "2147483648\t5\t3000000000\t\\N\t18446744073709551615\t3000000000\t4000000000"
        "\t5000000000\t5000000000\n"
    )


def test_zookeeper_info_leader(started_cluster):
    # The single-node Keeper is the leader although it reports `standalone` and no
    # followers, and it does not report `zk_pending_syncs`. 9994 is a ZooKeeper 3.6+ leader
    # without metrics, 9995 a Keeper observer, 9997 a ZooKeeper 3.4/3.5 leader with an
    # observer (`zk_followers` counts it) and 3 pending syncs; 9998 reports no state.
    assert node.query(
        "SELECT port, server_state, is_leader, followers, synced_followers, pending_syncs"
        " FROM system.zookeeper_info ORDER BY port"
    ) == (
        "9181\tstandalone\t1\t0\t0\t\\N\n"
        "9994\tleader\t1\t\\N\t\\N\t\\N\n"
        "9995\tstandalone\t0\t\\N\t\\N\t\\N\n"
        "9997\tleader\t1\t2\t1\t3\n"
        "9998\t\\N\t\\N\t\\N\t\\N\t\\N\n"
    )


def test_zookeeper_info_decimal_metrics(started_cluster):
    # ZooKeeper 3.6+ prints `zk_avg_latency` as a decimal (9992), and with PrometheusMetricsProvider every metric (9993).
    # Their fractional part is dropped, and -1.0 is the undetermined file descriptor count, like -1.
    assert node_decimal_metrics.query(
        "SELECT port, is_leader, avg_latency, max_latency, min_latency, packets_received, packets_sent,"
        " outstanding_requests, znode_count, watch_count, ephemerals_count, approximate_data_size, synced_followers,"
        " pending_syncs, open_file_descriptor_count, max_file_descriptor_count"
        " FROM system.zookeeper_info WHERE port != 9181 ORDER BY port"
    ) == (
        "9992\t1\t5\t42\t0\t47\t50\t0\t9\t1\t2\t197\t2\t0\t133\t524288\n"
        "9993\t1\t0\t42\t0\t12345678\t12345679\t0\t5\t0\t0\t197\t2\t0\t\\N\t524288\n"
    )


def test_zookeeper_info_file_descriptor_counts(started_cluster):
    # The same values from the real Keeper of this build: `mntr` prints the file
    # descriptor counts as unsigned numbers, and the textual -1 it reports for an
    # undetermined value must not wrap around to 2^64 - 1 (which is a valid value
    # on its own: an unlimited RLIMIT_NOFILE).
    open_fd, max_fd = (
        keeper.query(
            "SELECT open_file_descriptor_count, max_file_descriptor_count"
            " FROM system.zookeeper_info WHERE port = 9181"
        )
        .strip()
        .split("\t")
    )

    assert open_fd != "\\N" and 0 < int(open_fd) < 2**31
    assert max_fd != "\\N" and int(max_fd) >= int(open_fd)


def test_keeper_asynchronous_metrics_file_descriptor_counts(started_cluster):
    # The same contract on the sibling surface: `system.asynchronous_metrics` must
    # report an undetermined file descriptor count as -1, never as 2^64 - 1.
    keeper.query("SYSTEM RELOAD ASYNCHRONOUS METRICS")
    open_fd, max_fd = (
        keeper.query(
            "SELECT"
            " maxIf(value, metric = 'KeeperOpenFileDescriptorCount'),"
            " maxIf(value, metric = 'KeeperMaxFileDescriptorCount')"
            " FROM system.asynchronous_metrics"
            " WHERE metric IN ('KeeperOpenFileDescriptorCount', 'KeeperMaxFileDescriptorCount')"
        )
        .strip()
        .split("\t")
    )

    assert 0 < float(open_fd) < 2**31
    assert float(max_fd) == -1 or float(max_fd) >= float(open_fd)


def assert_node_row_is_null(row):
    # Only the columns from the config and `is_connected` have a value.
    fields = row.strip().split("\t")
    assert fields[:5] == ["zookeeper", "keeper", "9996", "2", "0"]
    assert fields[5:] == ["\\N"] * 33


def test_zookeeper_info_unreachable_node(started_cluster):
    # Nothing listens on keeper:9996.
    assert_node_row_is_null(
        keeper.query("SELECT * FROM system.zookeeper_info WHERE port = 9996 FORMAT TSV")
    )
    assert (
        keeper.query(
            "SELECT port, is_connected, is_readonly, version IS NOT NULL"
            " FROM system.zookeeper_info ORDER BY port"
        )
        == "9181\t1\t0\t1\n9996\t0\t\\N\t0\n9998\t1\t0\t1\n"
    )


def start_endpoint(script):
    keeper.exec_in_container(["rm", "-f", "/tmp/unresponsive_4lw.pid"])
    keeper.exec_in_container(["python3", "-c", script], detach=True)


def stop_endpoint():
    keeper.exec_in_container(
        [
            "bash",
            "-c",
            "pid=$(cat /tmp/unresponsive_4lw.pid); kill $pid;"
            " for _ in $(seq 100); do kill -0 $pid 2>/dev/null || break; sleep 0.1; done",
        ]
    )


def test_zookeeper_info_unresponsive_node(started_cluster):
    # Each four letter command waits for keeper:9996 at most
    # `operation_timeout_ms` (2000) of the `zookeeper` section.
    start_endpoint(UNRESPONSIVE_ENDPOINT)
    try:
        wait_for_endpoint(9996)
        assert_node_row_is_null(
            keeper.query(
                "SELECT * FROM system.zookeeper_info WHERE port = 9996 FORMAT TSV",
                timeout=60,
            )
        )
    finally:
        stop_endpoint()


def test_zookeeper_info_pending_connect_node(started_cluster):
    # The accept queue of keeper:9996 is full, so the kernel drops the SYN and
    # `connect` waits `connection_timeout_ms` (1000) per command.
    start_endpoint(FULL_BACKLOG_ENDPOINT)
    try:
        keeper.exec_in_container(
            [
                "bash",
                "-c",
                "for _ in $(seq 1200); do test -s /tmp/unresponsive_4lw.pid && exit 0;"
                " sleep 0.1; done; exit 1",
            ]
        )
        assert_node_row_is_null(
            keeper.query(
                "SELECT * FROM system.zookeeper_info WHERE port = 9996 FORMAT TSV",
                timeout=60,
            )
        )
    finally:
        stop_endpoint()
