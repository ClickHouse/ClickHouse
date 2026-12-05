import csv
import time

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/enable_keeper1.xml"], stay_alive=True
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/enable_keeper2.xml"], stay_alive=True
)
node3 = cluster.add_instance(
    "node3", main_configs=["configs/enable_keeper3.xml"], stay_alive=True
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster

    finally:
        cluster.shutdown()


def wait_nodes():
    keeper_utils.wait_nodes(cluster, [node1, node2, node3])


def get_mntr_metrics(node):
    data = keeper_utils.send_4lw_cmd(cluster, node, cmd="mntr")
    reader = csv.reader(data.split("\n"), delimiter="\t")
    result = {}
    for row in reader:
        if len(row) != 0:
            result[row[0]] = row[1]
    return result


def get_keeper_async_metric(node, name):
    value = node.query(
        f"SELECT value FROM system.asynchronous_metrics WHERE metric = '{name}'"
    ).strip()
    assert value != "", f"Asynchronous metric {name} is not exported"
    return float(value)


def test_leader_failover_metrics(started_cluster):
    """Metrics must advance only for the winner of an election preceded by a
    locally observed no-leader window, not merely exist in `mntr` output."""
    old_leader = None
    try:
        wait_nodes()

        old_leader = keeper_utils.get_leader(cluster, [node1, node2, node3])
        survivors = [n for n in [node1, node2, node3] if n.name != old_leader.name]

        # Zero the cumulative counters on the future election winner so the
        # assertions below measure only this failover.
        for node in survivors:
            keeper_utils.send_4lw_cmd(cluster, node, cmd="srst")

        # Kill the leader to force a real no-leader window and a re-election.
        old_leader.stop_clickhouse(kill=True)

        new_leader = None
        for _ in range(60):
            try:
                new_leader = keeper_utils.get_leader(cluster, survivors)
                break
            except Exception:
                time.sleep(1)
        assert (
            new_leader is not None
        ), "No new leader was elected after the old leader was killed"

        # The election window is closed in the `BecomeLeader` callback and the
        # leader-unavailability window at the next poll tick, so retry briefly.
        result = {}
        for _ in range(60):
            result = get_mntr_metrics(new_leader)
            if (
                int(result.get("zk_cnt_election_time", 0)) >= 1
                and int(result.get("zk_cnt_leader_unavailable_time", 0)) >= 1
            ):
                break
            time.sleep(1)

        assert int(result["zk_cnt_election_time"]) >= 1
        assert int(result["zk_sum_election_time"]) > 0
        assert int(result["zk_cnt_leader_unavailable_time"]) >= 1
        assert int(result["zk_sum_leader_unavailable_time"]) > 0
        assert int(result["zk_leader_uptime"]) >= 0

        # The same failover must be visible through `system.asynchronous_metrics`:
        # `srst` above cleared the previous values, so a non-zero reading here can
        # only come from the election this test forced. Asynchronous metrics are
        # recomputed once per `asynchronous_metrics_update_period_s`, so retry.
        last_election_time = 0.0
        last_unavailable_time = 0.0
        for _ in range(60):
            last_election_time = get_keeper_async_metric(
                new_leader, "KeeperLastLeaderElectionTime"
            )
            last_unavailable_time = get_keeper_async_metric(
                new_leader, "KeeperLastLeaderUnavailableTime"
            )
            if last_election_time > 0 and last_unavailable_time > 0:
                break
            time.sleep(1)

        assert last_election_time > 0
        assert last_unavailable_time > 0

        # A node that is not the leader reports zero for both metrics.
        for node in survivors:
            if node.name == new_leader.name:
                continue
            assert get_keeper_async_metric(node, "KeeperLastLeaderElectionTime") == 0
            assert get_keeper_async_metric(node, "KeeperLastLeaderUnavailableTime") == 0

        # Reset the active leader after it has recorded both values. Wait for
        # the asynchronous-metrics refresh to prove that `srst` clears them.
        keeper_utils.send_4lw_cmd(cluster, new_leader, cmd="srst")
        for _ in range(60):
            last_election_time = get_keeper_async_metric(
                new_leader, "KeeperLastLeaderElectionTime"
            )
            last_unavailable_time = get_keeper_async_metric(
                new_leader, "KeeperLastLeaderUnavailableTime"
            )
            if last_election_time == 0 and last_unavailable_time == 0:
                break
            time.sleep(1)

        assert last_election_time == 0
        assert last_unavailable_time == 0

        result = get_mntr_metrics(new_leader)
        assert int(result["zk_sum_leader_unavailable_time"]) == 0
        assert int(result["zk_cnt_leader_unavailable_time"]) == 0
        assert int(result["zk_sum_election_time"]) == 0
        assert int(result["zk_cnt_election_time"]) == 0
    finally:
        if old_leader is not None:
            old_leader.start_clickhouse()
        wait_nodes()


def get_keeper_config(node):
    zk = keeper_utils.get_fake_zk(cluster, node.name, timeout=5.0)
    try:
        return zk.get("/keeper/config")[0].decode().split("\n")
    finally:
        zk.stop()
        zk.close()


def wait_until(condition, timeout, message):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError(message)


def wait_for_config_line(node, line, timeout):
    config = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            config = get_keeper_config(node)
            if line in config:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise AssertionError(f"{node.name} does not show {line}, last config: {config}")


def test_priority_change_from_config_survives_leader_loss(started_cluster):
    nodes = [node1, node2, node3]
    wait_nodes()
    leader = keeper_utils.get_leader(cluster, nodes)
    followers = [node for node in nodes if node.name != leader.name]

    current = [
        line for line in get_keeper_config(leader) if line.startswith("server.3=")
    ]
    assert len(current) == 1, current
    old_priority = int(current[0].rsplit(";", 1)[1])
    new_priority = 6 if old_priority == 5 else 5

    def change_priority(node):
        node.replace_in_config(
            f"/etc/clickhouse-server/config.d/enable_keeper{node.name[-1]}.xml",
            f"<priority>{old_priority}</priority>",
            f"<priority>{new_priority}</priority>",
        )
        node.query("SYSTEM RELOAD CONFIG")

    for follower in followers:
        change_priority(follower)

    with PartitionManager() as pm:
        for follower in followers:
            pm.partition_instances(leader, follower)

        # The isolated leader asks for the change, but cannot commit it
        change_priority(leader)

        # Leadership moves before the partition heals, so the new leader never saw that request
        wait_until(
            lambda: any(keeper_utils.is_leader(cluster, node) for node in followers),
            60,
            "No new leader was elected while the old leader was isolated",
        )

    for node in nodes:
        wait_for_config_line(
            node, f"server.3=node3:9234;participant;{new_priority}", 90
        )


def get_priority(node, server_id):
    lines = [
        line
        for line in get_keeper_config(node)
        if line.startswith(f"server.{server_id}=")
    ]
    assert len(lines) == 1, lines
    return int(lines[0].rsplit(";", 1)[1])


def test_leader_own_zero_priority_from_config(started_cluster):
    nodes = [node1, node2, node3]
    wait_nodes()
    # A reload queues priority changes in server order, so server 1 leads to put its own 0 ahead of the other change
    deadline = time.monotonic() + 60
    while not keeper_utils.is_leader(cluster, node1):
        assert time.monotonic() < deadline, "node1 did not become leader"
        keeper_utils.send_4lw_cmd(cluster, node1, cmd="rqld")
        time.sleep(2)
    leader = node1
    leader_id, other_id = 1, 2
    leader_priority = get_priority(leader, leader_id)
    other_priority = get_priority(leader, other_id)
    new_other_priority = 8 if other_priority == 7 else 7

    def line(server_id, priority):
        return f"server.{server_id}=node{server_id}:9234;participant;{priority}"

    def set_priority(old, new):
        for node in nodes:
            node.replace_in_config(
                f"/etc/clickhouse-server/config.d/enable_keeper{node.name[-1]}.xml",
                f"<priority>{old}</priority>",
                f"<priority>{new}</priority>",
            )
            node.query("SYSTEM RELOAD CONFIG")

    try:
        set_priority(leader_priority, 0)

        # NuRaft refuses the leader's own 0, so the leader's later changes must still apply
        set_priority(other_priority, new_other_priority)
        for node in nodes:
            wait_for_config_line(node, line(other_id, new_other_priority), 30)

        # The members that kept the change apply it once another member leads
        keeper_utils.send_4lw_cmd(cluster, leader, cmd="ydld")
        for node in nodes:
            wait_for_config_line(node, line(leader_id, 0), 60)
    finally:
        set_priority(0, leader_priority)
        set_priority(new_other_priority, other_priority)

    for node in nodes:
        wait_for_config_line(node, line(leader_id, leader_priority), 60)
        wait_for_config_line(node, line(other_id, other_priority), 60)
