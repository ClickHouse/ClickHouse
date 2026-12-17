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


def test_in_flight_write_fails_once_new_leader_commits(started_cluster):
    keeper_utils.wait_nodes(cluster, nodes)
    leader = keeper_utils.get_leader(cluster, nodes)
    follower = next(node for node in nodes if node != leader)

    writer = get_fake_zk(follower)
    try:
        # Opens the follower's request stream to the leader.
        writer.create("/before_freeze", b"")

        with cluster.pause_container(leader.name):
            # The frozen leader never answers, so this write stays in flight on the follower until
            # the remaining two nodes elect a leader of a newer term.
            in_flight = writer.create_async("/in_flight", b"")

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
