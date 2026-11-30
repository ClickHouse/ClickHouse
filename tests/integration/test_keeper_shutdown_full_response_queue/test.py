import re

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node", main_configs=["configs/keeper_config.xml"], stay_alive=True
)

# More sessions than the 16 slots of the response queue (max_request_queue_size 4 in the config).
SESSIONS = 32


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def destroy_zk_client(zk):
    try:
        if zk:
            zk.stop()
            zk.close()
    except:
        pass


def test_shutdown_does_not_wait_for_full_response_queue(started_cluster):
    keeper_utils.wait_nodes(cluster, [node])

    clients = []
    try:
        clients = [
            keeper_utils.get_fake_zk(cluster, node.name) for _ in range(SESSIONS)
        ]

        # Keeps the dispatcher in shutdownRequests after its response thread is joined, while
        # nuraft's commit thread still applies the Close batch of all sessions.
        node.query("SYSTEM ENABLE FAILPOINT keeper_shutdown_delay_before_queue_check")

        # Without the fix every Close response that does not fit into the queue waits
        # operation_timeout_ms (5 s) on the commit thread, so the stop takes far longer than this.
        assert (
            node.stop_clickhouse(stop_wait_sec=30) is True
        ), "Keeper did not stop gracefully"

        lines = node.grep_in_log(
            "Trying to close\\|Response queue is too big for too long\\|Checking dispatcher queue byte accounting",
            only_latest=True,
        ).splitlines()
        starts = [i for i, l in enumerate(lines) if "Trying to close" in l]
        assert starts, f"the Close batch was never sent: {lines}"
        shutdown_lines = lines[starts[-1] :]

        # The Close batch must not fit into the queue, otherwise nothing waits even without the fix.
        closed = int(
            re.search(r"Trying to close (\d+) session", shutdown_lines[0]).group(1)
        )
        assert closed >= SESSIONS, shutdown_lines

        assert not any(
            "Response queue is too big for too long" in l for l in shutdown_lines
        ), shutdown_lines

        # The commit thread applied the Close batch after the response thread had stopped: its
        # responses were left in the queue for the final drain.
        checked = [l for l in shutdown_lines if "byte accounting" in l]
        assert checked, f"dispatcher never checked its queue byte accounting: {lines}"
        drained = int(re.search(r"drained (\d+) response bytes", checked[-1]).group(1))
        assert drained > 0, checked[-1]
    finally:
        for zk in clients:
            destroy_zk_client(zk)
        node.start_clickhouse()
