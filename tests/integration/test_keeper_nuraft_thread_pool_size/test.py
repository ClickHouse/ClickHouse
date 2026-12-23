import re

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)
# `nuraft_thread_pool_size` is 2.
node1 = cluster.add_instance("node1", main_configs=["configs/keeper_two_workers.xml"])
# `nuraft_thread_pool_size` is not set, so the default `max(16, number of CPU cores)` applies.
node2 = cluster.add_instance("node2", main_configs=["configs/keeper_default.xml"])

POOL_SIZE_MESSAGE = "NuRaft asio worker pool size"
# NuRaft names its asio workers `nuraft_w_<n>` (`asio_service_impl::worker_entry`). Its other threads are
# `nuraft_g_c*`, `nuraft_g_a*`, `nuraft_append`, `nuraft_commit` and `nuraft_snp_io`, and only the server
# process of the container has any of them.
COUNT_ASIO_WORKERS = "cat /proc/[0-9]*/task/*/comm 2>/dev/null | grep -c '^nuraft_w_' || true"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        keeper_utils.wait_nodes(cluster, [node1, node2])
        yield cluster
    finally:
        cluster.shutdown()


def get_conf(node):
    data = keeper_utils.send_4lw_cmd(cluster, node, cmd="conf")
    return dict(line.split("=", 1) for line in data.splitlines() if "=" in line)


def get_logged_pool_size(node):
    lines = node.grep_in_log(POOL_SIZE_MESSAGE, only_latest=True)
    found = re.findall(rf"{POOL_SIZE_MESSAGE}: (\d+) \((.+)\)", lines)
    assert found, lines
    size, source = found[-1]
    return int(size), source


def count_asio_workers(node):
    return int(node.exec_in_container(["bash", "-c", COUNT_ASIO_WORKERS], user="root").strip())


def wait_asio_workers(node, expected):
    # The workers are started with the Raft server, and each one names itself before it does anything else.
    wait_condition(lambda: count_asio_workers(node), lambda count: count == expected, max_attempts=30, delay=1)


def test_configured_pool_size(started_cluster):
    assert get_conf(node1)["nuraft_thread_pool_size"] == "2"
    assert get_logged_pool_size(node1) == (2, "from nuraft_thread_pool_size")
    wait_asio_workers(node1, 2)


def test_default_pool_size(started_cluster):
    assert get_conf(node2)["nuraft_thread_pool_size"] == "0"
    size, source = get_logged_pool_size(node2)
    assert source == "default: max(16, number of CPU cores)"
    assert size >= 16
    wait_asio_workers(node2, size)
