import time
from contextlib import ExitStack

import pytest
from kazoo.exceptions import ConnectionLoss

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
nodes = [
    cluster.add_instance(
        f"node{i}", main_configs=[f"configs/enable_keeper{i}.xml"], stay_alive=True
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


def get_fake_zk(node):
    # The session must outlive the leader freeze, and kazoo's own read timeout (2/3 of it) must
    # stay above the wait for the in-flight write below.
    return keeper_utils.get_fake_zk(cluster, node.name, timeout=60.0)


def wait_until_write_batch_started(node, batches_before):
    for _ in range(300):
        if (
            keeper_utils.get_profile_events(cluster, node)["KeeperWriteBatchCount"]
            > batches_before
        ):
            return
        time.sleep(0.1)
    assert False, f"{node.name} did not send the write to the leader"


def test_in_flight_write_fails_once_new_leader_commits(started_cluster):
    keeper_utils.wait_nodes(cluster, nodes)
    leader = keeper_utils.get_leader(cluster, nodes)
    follower, other = [node for node in nodes if node != leader]

    writer = get_fake_zk(follower)
    try:
        # Opens the follower's request stream to the leader.
        writer.create("/before_freeze", b"")

        with ExitStack() as leader_frozen:
            # Alone, the follower cannot elect a new leader however long the freezing takes, so
            # the write goes to the frozen leader.
            with cluster.pause_container(other.name):
                leader_frozen.enter_context(cluster.pause_container(leader.name))
                batches = keeper_utils.get_profile_events(cluster, follower)[
                    "KeeperWriteBatchCount"
                ]
                in_flight = writer.create_async("/in_flight", b"")
                wait_until_write_batch_started(follower, batches)

            # The write can no longer commit once the new leader commits its first entry: it must
            # fail then, not after `stream_in_flight_drain_timeout_ms`.
            with pytest.raises(ConnectionLoss):
                in_flight.get(timeout=20)

            # The follower serves writes again while the old leader is still frozen.
            after = get_fake_zk(follower)
            try:
                after.create("/after_new_leader", b"")
            finally:
                after.stop()
                after.close()

        keeper_utils.wait_nodes(cluster, nodes)
        for node in nodes:
            zk = get_fake_zk(node)
            try:
                zk.sync("/")
                assert zk.exists("/after_new_leader") is not None, node.name
                # The dropped write was never committed.
                assert zk.exists("/in_flight") is None, node.name
            finally:
                zk.stop()
                zk.close()
    finally:
        writer.stop()
        writer.close()


LEGACY_DISPATCHER_CONFIG = """<clickhouse>
    <keeper_server>
        <coordination_settings>
            <use_new_dispatcher>false</use_new_dispatcher>
        </coordination_settings>
    </keeper_server>
</clickhouse>"""


def wait_until_not_serving(node):
    for _ in range(600):
        if (
            keeper_utils.send_4lw_cmd(cluster, node, "mntr")
            == keeper_utils.NOT_SERVING_REQUESTS_ERROR_MSG
        ):
            return
        time.sleep(0.1)
    assert False, f"{node.name} still has a leader"


def test_legacy_dispatcher_read_waits_for_leader(started_cluster):
    keeper_utils.wait_nodes(cluster, nodes)
    node = nodes[2]
    others = nodes[:2]
    node.replace_config(
        "/etc/clickhouse-server/config.d/legacy_dispatcher.xml", LEGACY_DISPATCHER_CONFIG
    )
    node.restart_clickhouse()
    keeper_utils.wait_nodes(cluster, nodes)

    zk = get_fake_zk(node)
    try:
        zk.create("/legacy_read", b"value")

        with cluster.pause_container(others[0].name):
            with cluster.pause_container(others[1].name):
                # Alone, the node cannot elect a leader.
                wait_until_not_serving(node)
                read = zk.get_async("/legacy_read")
            # A leader is elected again; the read is served instead of failing.
            assert read.get(timeout=30)[0] == b"value"
    finally:
        zk.stop()
        zk.close()
