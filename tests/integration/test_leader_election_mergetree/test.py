import io
import json
import logging
import random
import re
import threading
import time

import pytest
from minio.error import S3Error

from helpers.cluster import ClickHouseCluster

logging.basicConfig(level=logging.INFO)

cluster = ClickHouseCluster(__file__)

# Explicit transactions (`test_transactional_partition_ddl_rejected_under_leader_election`) need a
# Keeper that advertises these feature flags: `TransactionManager` fails closed with
# `SUPPORT_IS_DISABLED` without them, and the harness randomizes every flag off by default. The
# list has to be repeated on every `add_instance` call because the parameter is stored on the
# cluster, so the last call would otherwise reset it.
KEEPER_FEATURE_FLAGS = [
    "filtered_list",
    "multi_read",
    "check_stat",
    "list_with_stat_and_data",
]

node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/config.d/storage_conf.xml",
        "configs/config.d/storage_policy_volume_priorities.xml",
        "configs/config.d/transactions.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/config.d/storage_conf.xml",
        "configs/config.d/storage_policy_volume_priorities.xml",
        "configs/config.d/transactions.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
node3 = cluster.add_instance(
    "node3",
    main_configs=[
        "configs/config.d/storage_conf.xml",
        "configs/config.d/transactions.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
# The feature contract is active/standby failover WITHOUT ClickHouse Keeper, so at
# least one multi-node scenario must run on nodes that have no Keeper configured at
# all — otherwise a hidden dependency on Keeper-backed startup or cleanup paths would
# go unnoticed (every node above starts with `with_zookeeper=True`). No
# `transactions.xml` here either: the experimental transaction log requires Keeper.
node4_no_keeper = cluster.add_instance(
    "node4_no_keeper",
    main_configs=["configs/config.d/storage_conf.xml"],
    with_minio=True,
    with_zookeeper=False,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)
node5_no_keeper = cluster.add_instance(
    "node5_no_keeper",
    main_configs=["configs/config.d/storage_conf.xml"],
    with_minio=True,
    with_zookeeper=False,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)

# `test_global_leader_election_default_does_not_load_lazy_replicated` needs a node whose
# server-wide `merge_tree` defaults turn `leader_election` on, and a table created *before* that
# default exists (`ReplicatedMergeTree` rejects the setting at create/attach). That means a restart
# with a new config file, so the node must be its own: a restart under such a default would fail to
# attach any eagerly loaded `MergeTree` table another test left behind. No object storage is needed
# either - the scenario is about a table that must never be loaded.
node6_global_leader_election_default = cluster.add_instance(
    "node6_global_leader_election_default",
    main_configs=["configs/config.d/no_system_logs.xml"],
    with_minio=False,
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=KEEPER_FEATURE_FLAGS,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


TABLE_SETTINGS = (
    "storage_policy = 's3', "
    "leader_election = true, "
    "leader_election_heartbeat_interval = 1, "
    "leader_election_session_timeout = 5"
)

# Fixed UUID so all nodes share the same S3 data path and lease file.
SHARED_UUID = "12345678-abcd-abcd-abcd-123456789abc"
SHARED_UUID_FO = "12345678-abcd-abcd-abcd-123456789abd"
SHARED_UUID_CONCURRENT = "12345678-abcd-abcd-abcd-123456789abe"


def create_table_on_first_node(node, table_name="test_le", uuid=SHARED_UUID):
    """Create the table on the first node (initializes the S3 directory)."""
    node.query(
        f"""
        CREATE TABLE {table_name} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )


def attach_table_on_second_node(node, table_name="test_le", uuid=SHARED_UUID):
    """Attach the table on the second node using the same UUID (shares S3 path)."""
    node.query(
        f"""
        ATTACH TABLE {table_name} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )


def is_leader(node, table_name="test_le"):
    """Check if the node considers itself the leader by attempting an insert.

    The probe value is `x = 0` and every count-based assertion in the test suite
    filters with `x > 0`, so the probe rows are not cleaned up: a cleanup would be
    one more write that only the leader can do, and a mutation of every table that
    is probed.

    `x` is named explicitly so that the probe also fits the tables of this module that
    carry more than that one column: a bare `VALUES (0)` is a `SYNTAX_ERROR` there, and
    the caller cannot tell that apart from a follower's refusal, so the table would look
    like it never elects a leader.
    """
    try:
        node.query(f"INSERT INTO {table_name} (x) VALUES (0)")
        return True
    except Exception as e:
        if "TABLE_IS_READ_ONLY" in str(e):
            return False
        raise


def wait_for_leader(nodes, timeout=60, table_name="test_le"):
    """Wait until exactly one node becomes the leader. Returns (leader, followers)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        followers = []
        for node in nodes:
            try:
                if is_leader(node, table_name):
                    leaders.append(node)
                else:
                    followers.append(node)
            except Exception:
                followers.append(node)
        if len(leaders) == 1 and len(followers) == len(nodes) - 1:
            return leaders[0], followers
        time.sleep(2)
    raise RuntimeError("Timed out waiting for exactly one leader")


def test_leader_elected(started_cluster):
    """Test that when two nodes share S3 storage, exactly one becomes leader."""
    create_table_on_first_node(node1)
    attach_table_on_second_node(node2)

    leader, followers = wait_for_leader([node1, node2])
    follower = followers[0]

    logging.info(f"Leader: {leader.name}, Follower: {follower.name}")

    # Leader can insert
    leader.query("INSERT INTO test_le VALUES (1), (2), (3)")
    assert leader.query("SELECT count() FROM test_le WHERE x > 0").strip() == "3"

    # Follower cannot insert
    error = ""
    try:
        follower.query("INSERT INTO test_le VALUES (100)")
    except Exception as e:
        error = str(e)
    assert "TABLE_IS_READ_ONLY" in error, f"Expected TABLE_IS_READ_ONLY, got: {error}"

    node1.query("DROP TABLE IF EXISTS test_le SYNC")
    node2.query("DROP TABLE IF EXISTS test_le SYNC")


def test_async_insert_rejected_before_queueing_on_follower(started_cluster):
    """A follower must reject `async_insert` before the query enters its queue."""
    table = "test_le_async_insert"
    uuid = "12345678-abcd-abcd-abcd-123456789ad0"
    stopped_leader = None

    try:
        create_table_on_first_node(node1, table, uuid)
        attach_table_on_second_node(node2, table, uuid)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        for value, wait_for_async_insert in [(101, 0), (102, 1)]:
            error = ""
            try:
                follower.query(
                    f"INSERT INTO {table} SETTINGS async_insert = 1, "
                    f"wait_for_async_insert = {wait_for_async_insert} VALUES ({value})"
                )
            except Exception as e:
                error = str(e)
            assert "TABLE_IS_READ_ONLY" in error, (
                "Expected follower async insert to be rejected before queueing, "
                f"got: {error}"
            )

        leader.stop_clickhouse()
        stopped_leader = leader

        new_leader, _ = wait_for_leader([follower], table_name=table)
        new_leader.query(f"INSERT INTO {table} VALUES (1)")
        assert new_leader.query(
            f"SELECT count() FROM {table} WHERE x IN (101, 102)"
        ).strip() == "0", "A follower-side async insert was flushed after takeover"
    finally:
        if stopped_leader:
            stopped_leader.start_clickhouse()
        node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node2.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_metrics(started_cluster):
    """Verify that `MergeTreeLeaderElection*` CurrentMetrics and ProfileEvents are wired up."""
    table = "test_metrics"
    uuid = "12345678-abcd-abcd-abcd-123456789abf"

    def metric(node, name):
        return int(node.query(
            f"SELECT value FROM system.metrics WHERE metric = '{name}'"
        ).strip())

    def event(node, name):
        result = node.query(
            f"SELECT value FROM system.events WHERE event = '{name}'"
        ).strip()
        return int(result) if result else 0

    # Baselines captured before the test creates its tables — other tests in this
    # module may have left counters above zero, so we measure deltas, not absolutes.
    baseline_leader = {n.name: metric(n, "MergeTreeLeaderElectionLeader") for n in [node1, node2]}
    baseline_follower = {n.name: metric(n, "MergeTreeLeaderElectionFollower") for n in [node1, node2]}
    baseline_acquired = {n.name: event(n, "MergeTreeLeaderElectionAcquired") for n in [node1, node2]}
    baseline_renewals = {n.name: event(n, "MergeTreeLeaderElectionLeaseRenewals") for n in [node1, node2]}

    node1.query(
        f"""
        CREATE TABLE {table} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )
    node2.query(
        f"""
        ATTACH TABLE {table} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )

    leader, followers = wait_for_leader([node1, node2], table_name=table)
    follower = followers[0]

    # Gauge: the leader gauge on the leader's node went up by 1; the follower gauge
    # on the follower's node went up by 1.
    assert metric(leader, "MergeTreeLeaderElectionLeader") - baseline_leader[leader.name] >= 1, (
        f"{leader.name} did not record itself in MergeTreeLeaderElectionLeader"
    )
    assert metric(follower, "MergeTreeLeaderElectionFollower") - baseline_follower[follower.name] >= 1, (
        f"{follower.name} did not record itself in MergeTreeLeaderElectionFollower"
    )

    # Counters: the leader should have acquired at least once and renewed at least
    # once. With `leader_election_heartbeat_interval = 1 s` the wait + sleep here
    # gives at least one renewal cycle.
    time.sleep(2)
    assert event(leader, "MergeTreeLeaderElectionAcquired") - baseline_acquired[leader.name] >= 1, (
        f"{leader.name} did not increment MergeTreeLeaderElectionAcquired"
    )
    assert event(leader, "MergeTreeLeaderElectionLeaseRenewals") - baseline_renewals[leader.name] >= 1, (
        f"{leader.name} did not increment MergeTreeLeaderElectionLeaseRenewals"
    )

    # Failover leg: these are the counters operators use to diagnose lease churn, so
    # exercise them through one real leadership change. Detaching the table on the
    # leader stops its election (recording `MergeTreeLeaderElectionLost` on that node)
    # and stops lease renewal, so the lease expires and the follower claims it
    # (recording `MergeTreeLeaderElectionLeaseTakeovers` on the follower's node).
    baseline_lost = {n.name: event(n, "MergeTreeLeaderElectionLost") for n in [node1, node2]}
    baseline_takeovers = {
        n.name: event(n, "MergeTreeLeaderElectionLeaseTakeovers") for n in [node1, node2]
    }

    leader.query(f"DETACH TABLE {table}")
    assert event(leader, "MergeTreeLeaderElectionLost") - baseline_lost[leader.name] >= 1, (
        f"{leader.name} did not increment MergeTreeLeaderElectionLost after losing leadership"
    )

    new_leader, _ = wait_for_leader([follower], table_name=table)
    assert new_leader is follower
    assert (
        event(follower, "MergeTreeLeaderElectionLeaseTakeovers")
        - baseline_takeovers[follower.name]
        >= 1
    ), f"{follower.name} did not increment MergeTreeLeaderElectionLeaseTakeovers after takeover"

    # Re-attach on the old leader (it rejoins as a follower) so the drop-time gauge
    # checks below cover both nodes again.
    leader.query(f"ATTACH TABLE {table}")

    # Drop the table and verify the gauges return to their pre-test baseline.
    node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node2.query(f"DROP TABLE IF EXISTS {table} SYNC")
    for n in [node1, node2]:
        assert metric(n, "MergeTreeLeaderElectionLeader") == baseline_leader[n.name], (
            f"{n.name} did not release MergeTreeLeaderElectionLeader after DROP "
            f"(now {metric(n, 'MergeTreeLeaderElectionLeader')}, baseline {baseline_leader[n.name]})"
        )
        assert metric(n, "MergeTreeLeaderElectionFollower") == baseline_follower[n.name], (
            f"{n.name} did not release MergeTreeLeaderElectionFollower after DROP "
            f"(now {metric(n, 'MergeTreeLeaderElectionFollower')}, baseline {baseline_follower[n.name]})"
        )


def test_failover(started_cluster):
    """Test that when the leader stops, the follower takes over."""
    create_table_on_first_node(node1, "test_fo", SHARED_UUID_FO)
    attach_table_on_second_node(node2, "test_fo", SHARED_UUID_FO)

    leader, followers = wait_for_leader([node1, node2], table_name="test_fo")
    follower = followers[0]

    logging.info(f"Leader: {leader.name}, Follower: {follower.name}")

    # Leader inserts data
    leader.query("INSERT INTO test_fo VALUES (1), (2), (3)")

    # Stop the leader
    leader.stop_clickhouse()

    # Wait for the follower to become leader (session_timeout = 5s)
    deadline = time.monotonic() + 60
    new_leader = False
    while time.monotonic() < deadline:
        try:
            follower.query("INSERT INTO test_fo VALUES (10)")
            new_leader = True
            break
        except Exception as e:
            if "TABLE_IS_READ_ONLY" in str(e):
                time.sleep(2)
                continue
            raise

    assert new_leader, "Follower did not become leader after original leader stopped"
    logging.info(f"New leader: {follower.name}")

    # Restart the old leader
    leader.start_clickhouse()

    # The old leader must come back up as a follower without ever accepting a write.
    # On startup `is_leader` is false, and the first heartbeat on a lease still held by
    # the new leader keeps it false — so any successful INSERT here would indicate a
    # dual-writer window (split-brain) and must fail the test immediately.
    #
    # We retry the INSERT for a bounded period to give the table time to load after
    # restart (a server-not-ready error is not the same as a dual-writer), but we
    # require every attempt to either fail with TABLE_IS_READ_ONLY or with a transient
    # startup error. A single successful INSERT fails the test.
    deadline = time.monotonic() + 60
    old_leader_is_readonly = False
    while time.monotonic() < deadline:
        try:
            leader.query("INSERT INTO test_fo VALUES (999)")
        except Exception as e:
            if "TABLE_IS_READ_ONLY" in str(e):
                old_leader_is_readonly = True
                break
            # Transient startup errors (e.g. server still loading) are tolerated.
            time.sleep(1)
            continue
        raise AssertionError(
            "Restarted old leader accepted a write while the new leader holds the lease "
            "(dual-writer / split-brain window detected)"
        )

    assert old_leader_is_readonly, "Restarted old leader did not become read-only"
    logging.info(f"Old leader {leader.name} is now read-only as expected")

    # The restarted old leader is now a follower. The failover contract requires it to
    # refresh and observe the row the new leader committed after takeover (x = 10), not
    # only the rows it wrote before failover (1, 2, 3). Follower part refresh is
    # asynchronous, so poll for a bounded period until the post-takeover write appears,
    # then assert the exact positive row set (the rejected x = 999 probes must be absent).
    expected = "1\n2\n3\n10"
    deadline = time.monotonic() + 60
    rows = ""
    while time.monotonic() < deadline:
        rows = leader.query("SELECT x FROM test_fo WHERE x > 0 ORDER BY x").strip()
        if rows == expected:
            break
        time.sleep(1)
    assert rows == expected, (
        "Restarted old leader (now follower) did not refresh to the full post-failover "
        f"row set; expected x in {{1, 2, 3, 10}}, got: {rows!r}"
    )

    node1.query("DROP TABLE IF EXISTS test_fo SYNC")
    node2.query("DROP TABLE IF EXISTS test_fo SYNC")


# Settings for the concurrent test: tighten the lease so leadership churn is observable
# within a 30-second test window. `leader_election_session_timeout` must be at least
# 3x `leader_election_heartbeat_interval`.
TABLE_SETTINGS_CONCURRENT = (
    "storage_policy = 's3', "
    "leader_election = true, "
    "leader_election_heartbeat_interval = 1, "
    "leader_election_session_timeout = 3"
)


def create_concurrent_table_on_first_node(node, table_name, uuid):
    node.query(
        f"""
        CREATE TABLE {table_name} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS_CONCURRENT}
        """
    )


def attach_concurrent_table(node, table_name, uuid):
    node.query(
        f"""
        ATTACH TABLE {table_name} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS_CONCURRENT}
        """
    )


def test_concurrent_inserts_with_restarts(started_cluster):
    """
    Stress test: three nodes share an S3 path with `leader_election = true`. Each node
    spawns a worker that inserts in a tight loop while a chaos thread restarts random
    nodes. After 30 seconds the test validates:

      - At any moment in time, at most one node accepted inserts (leader exclusivity).
      - At least one merge happened (background processing on the leader is alive).
      - Total row count, distinct keys, and per-node markers all reconcile with the
        worker's locally-recorded successful inserts (no data loss, no phantom writes).
    """
    table = "test_concurrent"
    nodes = [node1, node2, node3]

    create_concurrent_table_on_first_node(node1, table, SHARED_UUID_CONCURRENT)
    attach_concurrent_table(node2, table, SHARED_UUID_CONCURRENT)
    attach_concurrent_table(node3, table, SHARED_UUID_CONCURRENT)

    # Wait for an initial leader so workers don't all start in a bootstrap-flap window.
    initial_leader, _ = wait_for_leader(nodes, table_name=table)

    stop_event = threading.Event()
    records_lock = threading.Lock()
    records = []  # (node_name, start_monotonic, end_monotonic, success, value)

    def insert_worker(node, node_idx):
        # Per-node value space keeps inserts globally unique so we can audit data loss.
        # 10**9 leaves room for many inserts per node within UInt64. We start at
        # `base + 1` so we never collide with the `x = 0` probe used by `is_leader`.
        base = (node_idx + 1) * 1_000_000_000
        counter = 0
        while not stop_event.is_set():
            counter += 1
            value = base + counter
            start = time.monotonic()
            try:
                node.query(f"INSERT INTO {table} VALUES ({value})", timeout=8)
                end = time.monotonic()
                with records_lock:
                    records.append((node.name, start, end, True, value))
            except Exception:
                end = time.monotonic()
                with records_lock:
                    records.append((node.name, start, end, False, value))
                # Brief backoff on failure to avoid hammering a node that's
                # restarting or refusing as a follower.
                if not stop_event.is_set():
                    time.sleep(0.1)

    def chaos_worker():
        # Restart nodes one after another so every node — including the leader —
        # is taken down at least once during the run. With three nodes and one
        # stopped at a time we always keep two live nodes; one of them must be
        # (or become) the leader within `leader_election_session_timeout`.
        #
        # When we kill the leader we MUST keep it down longer than
        # `leader_election_session_timeout` (3 s here); otherwise the leader
        # comes back before the lease expires and silently reclaims its role,
        # so the test never observes a failover.
        #
        # Take down the current leader first. Only killing the leader forces a
        # failover (followers are already read-only), so if it lands late in the
        # kill order it may never be reached within the test window: on slow
        # builds a single kill-and-restart cycle can take ~15 s, so only two of
        # three cycles fit in 30 s. Killing the leader up front guarantees a
        # failover early in the run regardless of build speed.
        rng = random.Random(20260506)
        order = list(nodes)
        rng.shuffle(order)
        order.remove(initial_leader)
        order.insert(0, initial_leader)
        idx = 0
        while not stop_event.is_set():
            wait = rng.uniform(1.0, 2.0)
            end_wait = time.monotonic() + wait
            while time.monotonic() < end_wait and not stop_event.is_set():
                time.sleep(0.2)
            if stop_event.is_set():
                break
            target = order[idx % len(order)]
            idx += 1
            logging.info(f"Chaos: killing {target.name}")
            try:
                target.stop_clickhouse(kill=True)
            except Exception as e:
                logging.warning(f"Chaos: kill of {target.name} failed: {e}")
                continue
            # Stay down past the session timeout so a follower can claim the lease.
            down_for = rng.uniform(4.0, 5.0)
            down_until = time.monotonic() + down_for
            while time.monotonic() < down_until:
                time.sleep(0.2)
            try:
                target.start_clickhouse()
                logging.info(f"Chaos: {target.name} back online")
            except Exception as e:
                logging.warning(f"Chaos: start of {target.name} failed: {e}")

    workers = [
        threading.Thread(target=insert_worker, args=(n, i), name=f"insert-{n.name}")
        for i, n in enumerate(nodes)
    ]
    chaos = threading.Thread(target=chaos_worker, name="chaos")

    test_duration = 30
    for w in workers:
        w.start()
    chaos.start()

    time.sleep(test_duration)
    stop_event.set()

    chaos.join(timeout=120)
    for w in workers:
        w.join(timeout=120)

    assert not chaos.is_alive(), "Chaos worker did not exit"
    for w in workers:
        assert not w.is_alive(), f"Insert worker {w.name} did not exit"

    # Make sure every node is up before validation. The chaos worker may have left
    # one node mid-restart at the moment it observed `stop_event`.
    for n in nodes:
        try:
            n.query("SELECT 1", timeout=5)
        except Exception:
            try:
                n.start_clickhouse()
            except Exception as e:
                logging.warning(f"Could not bring {n.name} back up: {e}")

    successes = [r for r in records if r[3]]
    failures = [r for r in records if not r[3]]
    logging.info(
        f"Total attempts: {len(records)}, successes: {len(successes)}, failures: {len(failures)}"
    )
    by_node = {}
    for r in successes:
        by_node.setdefault(r[0], []).append(r)
    for name, rs in by_node.items():
        logging.info(f"  {name}: {len(rs)} successful inserts")

    assert len(successes) > 0, "No successful inserts at all — chaos broke the cluster"

    # Invariant 1: at any moment, at most one node accepted inserts. We measure each
    # insert as a python-side `[start, end]` window — a superset of the actual
    # server-side write window — so any real split-brain shows up here. Sweep the
    # events in time order and assert that whenever one node has an open window,
    # no other node opens a window before it closes. Allow a small tolerance for
    # client-RPC overhead and host-clock noise (sub-tolerance overlaps would be
    # ambiguous between real concurrency and measurement skew).
    GRACE = 0.1  # 100 ms
    events = []
    for r in successes:
        events.append((r[1], 1, r))   # 1 = start; sort starts after ends at same time
        events.append((r[2] + GRACE, 0, r))  # 0 = end; extend by GRACE
    events.sort(key=lambda e: (e[0], e[1]))
    active = {}  # node_name -> count of currently-open insert windows
    for _, kind, r in events:
        node_name = r[0]
        if kind == 1:
            other_active = [n for n, c in active.items() if c > 0 and n != node_name]
            if other_active:
                raise AssertionError(
                    f"Two nodes accepted inserts at the same time (split-brain):\n"
                    f"  starting on {node_name}: window [{r[1]:.3f}, {r[2]:.3f}] value={r[4]}\n"
                    f"  still open on: {other_active}"
                )
            active[node_name] = active.get(node_name, 0) + 1
        else:
            active[node_name] -= 1

    # Invariant 2: leadership actually moved between nodes during the run. The chaos
    # thread keeps the leader down past the 3-second session timeout, so a follower
    # has to claim leadership to keep the workload progressing. If only one node
    # ever succeeded, the chaos thread didn't exercise failover.
    assert len(by_node) >= 2, (
        f"Only {len(by_node)} node(s) ever accepted inserts: {list(by_node.keys())}. "
        f"Failover did not occur during the test."
    )

    # Invariant 3: data integrity on failover. The active/standby contract is that
    # whoever holds the lease can serve the full history — not just the rows that
    # node happened to write. After leadership stabilises post-chaos, the elected
    # leader must see every successful insert from every previous epoch, and only
    # values we attempted.
    success_values = set(r[4] for r in successes)
    attempted_values = set(r[4] for r in records)
    leader, _followers = wait_for_leader(nodes, table_name=table)
    # `wait_for_leader` writes `x = 0` probes via `is_leader`; the table cannot
    # delete them on `s3_plain_rewritable`, so exclude them here. Worker inserts
    # always use `x >= base + 1` (base >= 10**9), so no real row is filtered out.
    rows_str = leader.query(f"SELECT x FROM {table} WHERE x > 0", timeout=30)
    leader_visible = {int(line) for line in rows_str.strip().split("\n") if line}
    logging.info(f"  elected leader {leader.name}: sees {len(leader_visible)} rows")

    missing = success_values - leader_visible
    if missing:
        sample = sorted(missing)[:10]
        raise AssertionError(
            f"Failover data loss: {len(missing)} of {len(success_values)} successful "
            f"inserts not visible on the elected leader {leader.name}. "
            f"Sample missing values: {sample}"
        )

    extra = leader_visible - attempted_values
    if extra:
        sample = sorted(extra)[:10]
        raise AssertionError(
            f"Phantom rows: {len(extra)} values on the elected leader that we never "
            f"tried to insert. Sample: {sample}"
        )

    # Invariant 4: merges happened. Each insert produces a part; the leader's
    # background scheduler must have merged at least some of them. With shared
    # metadata every node observes the same active-part set, so reading from the
    # leader is sufficient.
    count_str = leader.query(
        f"SELECT count() FROM system.parts "
        f"WHERE table = '{table}' AND active"
    ).strip()
    active_parts = int(count_str)
    expected_count = len(success_values)
    logging.info(f"Inserts: {expected_count}, active parts on leader {leader.name}: {active_parts}")
    assert active_parts < expected_count, (
        f"No merges happened: {active_parts} active parts for {expected_count} inserts"
    )

    for n in nodes:
        try:
            n.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


# UUIDs for the regression tests below — each test uses a unique S3 prefix so it
# can run independently of the others.
SHARED_UUID_BLOCKNUM = "12345678-abcd-abcd-abcd-12345678ab01"
SHARED_UUID_ALTER = "12345678-abcd-abcd-abcd-12345678ab02"
SHARED_UUID_RENAME = "12345678-abcd-abcd-abcd-12345678ab03"
SHARED_UUID_VISIBILITY = "12345678-abcd-abcd-abcd-12345678ab04"
SHARED_UUID_FOLLOWER_REFRESH = "12345678-abcd-abcd-abcd-12345678ab05"
SHARED_UUID_EPOCH = "12345678-abcd-abcd-abcd-12345678ab06"


def ensure_node_up(node, timeout=60):
    """Bring `node` back up if it was left stopped by a previous failed test."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            node.query("SELECT 1", timeout=5)
            return
        except Exception:
            try:
                node.start_clickhouse()
            except Exception:
                time.sleep(1)
                continue
            time.sleep(1)
    raise RuntimeError(f"Could not bring {node.name} back up within {timeout}s")


# Note on block-number safety on failover:
#
# The leader-election callback advances `increment` to
#   `max(local_max_block_number, getMaxBlockNumberFromObjectStorage())`
# before background writes are enabled, so a freshly elected leader can never
# allocate a block number that collides with a part the previous leader
# committed on shared storage. The chaos test above (`test_chaos_failover`)
# exercises this path on `s3_plain_rewritable`, where the object key IS the
# part path and a colliding block number would produce a real conflict.


def test_alter_rejected_under_leader_election(started_cluster):
    """
    Regression: any ALTER that mutates table structure or settings would leave
    followers with stale metadata. Reject all such ALTERs; allow only comment
    changes. Verified on both the leader and the follower.
    """
    for n in (node1, node2):
        ensure_node_up(n)
    table = "test_alter"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_ALTER)
        attach_table_on_second_node(node2, table, SHARED_UUID_ALTER)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        # `DROP COLUMN x` is intentionally omitted: the table has only `x`, so the
        # alter interpreter rejects it with `Cannot DROP all columns` before
        # reaching `StorageMergeTree::alter` — that rejection is correct but
        # tests a different code path than the leader-election guard.
        cases = [
            ("ADD COLUMN", f"ALTER TABLE {table} ADD COLUMN y UInt32"),
            ("MODIFY COLUMN", f"ALTER TABLE {table} MODIFY COLUMN x Int64"),
            ("MODIFY TTL", f"ALTER TABLE {table} MODIFY TTL toStartOfDay(toDateTime(0)) + INTERVAL 1 DAY"),
            ("ADD INDEX", f"ALTER TABLE {table} ADD INDEX idx_x x TYPE minmax GRANULARITY 1"),
            ("MODIFY SETTING", f"ALTER TABLE {table} MODIFY SETTING merge_max_block_size = 1024"),
        ]
        for label, sql in cases:
            # `StorageMergeTree::checkAlterIsPossible` runs on every node from
            # `InterpreterAlterQuery::executeToTable`, before any read-only gate,
            # so a non-comment `ALTER` is rejected with `SUPPORT_IS_DISABLED` on
            # the follower exactly like on the leader — a follower must NOT
            # report `TABLE_IS_READ_ONLY` here (that is reserved for writes).
            for node, role, accepted in [
                (leader, "leader", ("SUPPORT_IS_DISABLED", "leader_election")),
                (follower, "follower", ("SUPPORT_IS_DISABLED", "leader_election")),
            ]:
                try:
                    node.query(sql)
                except Exception as e:
                    msg = str(e)
                    if any(s in msg for s in accepted):
                        continue
                    raise AssertionError(
                        f"{label} on {role}: expected one of {accepted}, got: {msg}"
                    )
                raise AssertionError(
                    f"{label} on {role}: expected rejection, query succeeded"
                )

        # COMMENT TABLE must still work on the leader (and only the leader).
        leader.query(f"ALTER TABLE {table} MODIFY COMMENT 'leader-only comment'")
        try:
            follower.query(f"ALTER TABLE {table} MODIFY COMMENT 'follower comment'")
        except Exception as e:
            assert "TABLE_IS_READ_ONLY" in str(e), (
                f"Follower COMMENT TABLE: expected TABLE_IS_READ_ONLY, got: {e}"
            )
        else:
            raise AssertionError("Follower COMMENT TABLE should have been rejected")
    finally:
        for n in (node1, node2):
            try:
                n.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


def test_rename_rejected_under_leader_election(started_cluster):
    """
    Regression: `RENAME TABLE` must be rejected under `leader_election` on both
    the leader and a follower. The rejection lives in
    `StorageMergeTree::checkTableCanBeRenamed` (not only in `rename`), because
    the default `Atomic` database renames a table through
    `checkTableCanBeRenamed` + `renameInMemory` and never calls
    `StorageMergeTree::rename` — only the deprecated on-disk/`Ordinary` path does.
    """
    for n in (node1, node2):
        ensure_node_up(n)
    table = "test_rename"
    new_table = "test_rename_new"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_RENAME)
        attach_table_on_second_node(node2, table, SHARED_UUID_RENAME)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        # `StorageMergeTree::checkTableCanBeRenamed` rejects the rename on every
        # node before any read-only gate runs, so both the leader and the
        # follower must report `SUPPORT_IS_DISABLED`, never `TABLE_IS_READ_ONLY`.
        for node, role, accepted in [
            (leader, "leader", ("SUPPORT_IS_DISABLED", "leader_election")),
            (follower, "follower", ("SUPPORT_IS_DISABLED", "leader_election")),
        ]:
            try:
                node.query(f"RENAME TABLE {table} TO {new_table}")
            except Exception as e:
                msg = str(e)
                if any(s in msg for s in accepted):
                    continue
                raise AssertionError(
                    f"RENAME on {role}: expected one of {accepted}, got: {msg}"
                )
            raise AssertionError(
                f"RENAME on {role}: expected rejection, query succeeded"
            )
    finally:
        for n in (node1, node2):
            for t in (table, new_table):
                try:
                    n.query(f"DROP TABLE IF EXISTS {t} SYNC")
                except Exception:
                    pass


def test_local_disk_rejects_leader_election(started_cluster):
    """
    Regression: `leader_election` on the default local-disk policy must be
    rejected at create. The local disk is not an `S3`/`Azure` object storage
    backend, so the active/standby contract cannot be satisfied — followers
    have no way to see parts the leader wrote.
    """
    ensure_node_up(node1)
    table = "test_local_disk_rejected"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS leader_election = 1
            """
        )
    except Exception as e:
        msg = str(e)
        assert "leader_election" in msg and "backend" in msg, (
            f"Expected rejection mentioning `leader_election` and the unsupported backend, got: {msg}"
        )
        return
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass
    raise AssertionError(
        "MergeTree with leader_election=1 on the default local disk policy "
        "should have been rejected at CREATE"
    )


def test_local_metadata_rejects_leader_election(started_cluster):
    """
    Regression: `leader_election` on a plain `s3` disk with `metadata_type = local`
    must be rejected at create. The object storage is shared, but the metadata is
    per-replica — after a failover, the new leader would not see the previous
    leader's parts in its local metadata. This is the second rejection path in
    `StorageMergeTree`'s constructor, distinct from the unsupported-backend path
    exercised by `test_local_disk_rejects_leader_election`.
    """
    ensure_node_up(node1)
    table = "test_local_md_rejected"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS storage_policy = 's3_local_md', leader_election = 1
            """
        )
    except Exception as e:
        msg = str(e)
        assert "leader_election" in msg and "metadata" in msg, (
            f"Expected rejection mentioning `leader_election` and metadata, got: {msg}"
        )
        return
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass
    raise AssertionError(
        "MergeTree with leader_election=1 on an S3 disk with local metadata "
        "should have been rejected at CREATE"
    )


def test_mixed_policy_rejects_leader_election(started_cluster):
    """
    Regression: `leader_election` must validate **every** disk in the storage policy,
    not only the first volume. A policy whose first volume is a valid shared
    `plain_rewritable` `S3` disk but whose second volume is invalid (a local disk, or
    an `S3` disk with `metadata_type = local`) could still strand parts on a
    node-invisible disk via `TTL`-driven moves or a volume overflow, so it must be
    rejected at create. A regression back to checking only the primary volume would
    accept both policies below.
    """
    ensure_node_up(node1)
    for policy, table, offending_disk, expected_word in [
        ("s3_mixed_local_md", "test_mixed_local_md_rejected", "s3_local_md", "metadata"),
        ("s3_mixed_local_disk", "test_mixed_local_disk_rejected", "default", "backend"),
    ]:
        rejected = False
        try:
            node1.query(
                f"""
                CREATE TABLE {table} (x UInt64)
                ENGINE = MergeTree ORDER BY x
                SETTINGS storage_policy = '{policy}', leader_election = 1
                """
            )
        except Exception as e:
            msg = str(e)
            assert "leader_election" in msg and expected_word in msg, (
                f"Expected rejection of policy `{policy}` mentioning `leader_election` "
                f"and {expected_word}, got: {msg}"
            )
            assert f"'{offending_disk}'" in msg, (
                f"Expected the rejection of policy `{policy}` to name the offending "
                f"second-volume disk `{offending_disk}` (proving validation went past "
                f"the first volume), got: {msg}"
            )
            rejected = True
        finally:
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass
        assert rejected, (
            f"MergeTree with leader_election=1 on mixed policy `{policy}` (valid shared "
            "first volume, invalid second volume) should have been rejected at CREATE"
        )


def test_follower_sees_leader_writes(started_cluster):
    """
    Regression: a follower must periodically re-scan shared object storage so that
    `SELECT` observes parts the current leader has committed since the follower
    started up. Without the follower-side refresh, follower reads would lag
    indefinitely until takeover or restart.
    """
    for n in (node1, node2):
        ensure_node_up(n)
    table = "test_follower_refresh"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_FOLLOWER_REFRESH)
        attach_table_on_second_node(node2, table, SHARED_UUID_FOLLOWER_REFRESH)

        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]
        logging.info(f"Leader: {leader.name}, Follower: {follower.name}")

        leader.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        # The follower's refresh task runs at the heartbeat cadence (1 s in
        # `TABLE_SETTINGS`). Allow several cycles before failing.
        #
        # The table is created fresh here and every row inserted matches `x > 0`, so the
        # committed row set is known exactly. Assert the exact rows rather than "at least
        # as many as expected": a refresh that double-loads a part or leaves a stale
        # covered part active would satisfy a `>=` bound while the follower's view is
        # wrong, which is precisely the regression this test exists to catch.
        def wait_for_follower_rows(expected_rows):
            deadline = time.monotonic() + 60
            seen = None
            while time.monotonic() < deadline:
                seen = follower.query(
                    f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
                ).split()
                if seen == expected_rows:
                    break
                time.sleep(1)
            return seen

        expected = ["1", "2", "3"]
        seen = wait_for_follower_rows(expected)
        assert seen == expected, (
            f"Follower did not converge to the leader's parts after the refresh interval "
            f"(saw {seen}, expected exactly {expected})"
        )

        # A second batch from the leader must also become visible on the follower.
        leader.query(f"INSERT INTO {table} VALUES (4), (5)")
        expected = ["1", "2", "3", "4", "5"]
        seen = wait_for_follower_rows(expected)
        assert seen == expected, (
            f"Follower did not converge to the leader's second batch after refresh "
            f"(saw {seen}, expected exactly {expected})"
        )
    finally:
        for n in (node1, node2):
            try:
                n.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


def test_replicated_mergetree_rejects_leader_election(started_cluster):
    """
    Regression: `leader_election` is implemented only for `MergeTree`. Setting it
    on `ReplicatedMergeTree` would be a confusing no-op. Reject at CREATE,
    *before* any ZooKeeper interaction, so the test does not require ZooKeeper.
    """
    ensure_node_up(node1)
    table = "test_repl_rejected"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} (x UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}/{{shard}}', '{{replica}}')
            ORDER BY x
            SETTINGS leader_election = 1
            """
        )
    except Exception as e:
        msg = str(e)
        assert "leader_election" in msg and "MergeTree" in msg, (
            f"Expected rejection mentioning `leader_election` and engine, got: {msg}"
        )
        return
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass
    raise AssertionError(
        "ReplicatedMergeTree with leader_election=1 should have been rejected at CREATE"
    )


def test_readonly_table_rejects_leader_election(started_cluster):
    """
    Regression: a `table_readonly` table skips `StorageMergeTree::startup`, which is where the
    leader-election task is created. Allowing it to be attached would let a later setting change
    turn it into a writer without a lease, so reject the unsafe configuration at CREATE.
    """
    ensure_node_up(node1)
    table = "test_readonly_leader_election_rejected"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, table_readonly = 1
            """
        )
    except Exception as e:
        msg = str(e)
        assert "table_readonly" in msg and "leader_election" in msg, (
            f"Expected rejection mentioning both settings, got: {msg}"
        )
        return
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass
    raise AssertionError(
        "MergeTree with table_readonly=1 and leader_election=1 should have been rejected at CREATE"
    )


def test_commit_rejected_on_stale_leadership_epoch(started_cluster):
    """
    Regression for the commit-time epoch fence (`assertWritableLeaderAtEpoch`): a write must not
    publish a part if leadership was lost (and possibly reacquired) between the write's admission
    and its commit. A non-refresh `Transaction::commit` that raced a leadership change could
    otherwise rename a part onto shared storage that a new leader then activates.

    The `merge_tree_leader_election_stale_epoch_before_commit` failpoint deterministically makes
    `MergeTreeSink::commitPart` present an admission epoch older than the current one, so the real
    pre-rename guard rejects the INSERT. Because the guard runs BEFORE the rename that publishes
    the part, the rejected INSERT must leave no new part behind (no orphan a new leader could later
    activate) — this is what the test asserts via the unchanged row count.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    table = "test_epoch_fence"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_EPOCH)
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            rejected = False
            try:
                node1.query(f"INSERT INTO {table} VALUES (10)")
            except Exception as e:
                msg = str(e)
                assert "Leadership epoch" in msg or "stale lease" in msg, (
                    f"INSERT was rejected, but not by the leadership-epoch fence: {msg}"
                )
                rejected = True
            assert rejected, "INSERT under a stale leadership epoch should have been rejected"

            # The rejection must happen before the publishing rename: no new part is committed.
            assert (
                int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3
            ), "A part was published despite the stale-epoch rejection (orphan part)"
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared the same INSERT succeeds and becomes visible.
        node1.query(f"INSERT INTO {table} VALUES (10)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DDL_EPOCH = "12345678-abcd-abcd-abcd-12345678ab07"
SHARED_UUID_DDL_CLEANUP = "12345678-abcd-abcd-abcd-12345678ab08"


def test_partition_ddl_rejected_on_stale_leadership_epoch(started_cluster):
    """
    Regression for the admission-epoch fence on the partition-DDL publish paths: `TRUNCATE`,
    `DROP PARTITION` (via `renameAndCommitEmptyParts`) and `ATTACH PARTITION` (via
    `renameTempPartAndAdd`) must not publish parts into the shared prefix if leadership was lost
    (and possibly reacquired) between the DDL's admission and the first non-temporary rename.

    The `merge_tree_leader_election_stale_epoch_before_commit` failpoint (which now fires inside
    `assertWritableLeaderAtEpoch`, covering every fenced path) deterministically presents a stale
    admission epoch, so each DDL must be rejected BEFORE anything becomes visible.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    table = "test_ddl_epoch_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DDL_EPOCH}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # TRUNCATE: the covering empty parts must not be published under a stale epoch.
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"TRUNCATE TABLE {table}")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "TRUNCATE was rejected but the covering empty parts were still published"
            )

            # DROP PARTITION: same fence, same invariant.
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"ALTER TABLE {table} DROP PARTITION 1")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "DROP PARTITION was rejected but the covering empty parts were still published"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # ATTACH PARTITION: detach with the failpoint cleared, then attach under a stale epoch.
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2, (
                "ATTACH PARTITION was rejected but the part was still published"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared the same DDLs succeed.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
        node1.query(f"TRUNCATE TABLE {table}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


def test_cleanup_skipped_on_stale_lease_after_partition_ddl(started_cluster):
    """
    Regression for the post-DDL cleanup gate: if the lease goes stale between a non-transactional
    `TRUNCATE` / `DROP PARTITION` committing its covering empty parts and the synchronous cleanup,
    the stale node must skip `clearEmptyParts` (and the rest of the destructive cleanup) — else it
    would drop the covering empty parts while the covered old parts remain on disk, letting the old
    data reappear later.

    The `merge_tree_leader_election_stale_lease_cleanup` failpoint makes `canRunDestructiveCleanup`
    report a stale lease, so the DDL itself succeeds but the cleanup is skipped: the covered parts
    must remain on disk (as `Outdated`) together with their covering empty parts.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_cleanup"
    table = "test_ddl_cleanup_gate"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DDL_CLEANUP}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, old_parts_lifetime = 1
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # The DDL itself succeeds (the empty parts commit before the lease goes stale) ...
            node1.query(f"TRUNCATE TABLE {table}")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

            # ... but the destructive cleanup is skipped: the covered old parts must still be on
            # disk (Outdated), not removed by a node whose lease is stale.
            outdated = int(
                node1.query(
                    f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                    f" AND table = '{table}' AND NOT active"
                ).strip()
            )
            assert outdated > 0, (
                "The stale node removed the covered parts despite the stale lease"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The table stays truncated after the lease is fresh again.
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_BROKEN = "12345678-abcd-abcd-abcd-12345678ab09"


def directory_paths_on_storage():
    """Yields `(object name of its prefix.path, logical path)` for every directory of the `plain_rewritable` disk.

    The disk stores each logical directory under a random remapped prefix:
    `data/__meta/<prefix>/prefix.path` holds the logical directory path, and the
    directory's files live flat under `data/<prefix>/`.

    A server may remove a directory between the listing and the read of its `prefix.path`.
    Such a directory is skipped: it is gone.
    """
    for obj in cluster.minio_client.list_objects(
        cluster.minio_bucket, "data/__meta/", recursive=True
    ):
        if not obj.object_name.endswith("/prefix.path"):
            continue
        try:
            response = cluster.minio_client.get_object(
                cluster.minio_bucket, obj.object_name
            )
        except S3Error as e:
            if e.code == "NoSuchKey":
                continue
            raise
        try:
            content = response.read().decode().strip()
        finally:
            response.close()
            response.release_conn()
        yield obj.object_name, content


def find_part_object_key_prefix(uuid, part_name):
    """Locate the S3 key prefix of a part directory on the `plain_rewritable` disk, see `directory_paths_on_storage`."""
    for object_name, content in directory_paths_on_storage():
        if uuid in content and content.rstrip("/").endswith("/" + part_name):
            return object_name.replace("__meta/", "", 1)[: -len("prefix.path")]
    return None


def corrupt_part_on_storage(uuid, part_name, payload):
    """Overwrite, on the object storage, the object that a server reads when it opens the part, so that the
    server classifies the part as broken.

    A part in packed storage keeps its files in one object, `data.packed`, which starts with the index of the
    files. Otherwise every file of the part is an object, and `checksums.txt` is read when the part is loaded.
    Which storage a small part gets depends on the settings of the table and on their defaults
    (see `min_bytes_for_full_part_storage`).
    """
    key_prefix = find_part_object_key_prefix(uuid, part_name)
    assert key_prefix, f"Could not locate part {part_name} on the object storage"
    file_names = {
        obj.object_name[len(key_prefix) :]
        for obj in cluster.minio_client.list_objects(cluster.minio_bucket, key_prefix)
    }
    file_name = "data.packed" if "data.packed" in file_names else "checksums.txt"
    assert file_name in file_names, (
        f"Part {part_name} has neither `data.packed` nor `checksums.txt`: {sorted(file_names)}"
    )
    cluster.minio_client.put_object(
        cluster.minio_bucket,
        key_prefix + file_name,
        io.BytesIO(payload),
        len(payload),
    )


def test_broken_part_detached_on_takeover(started_cluster):
    """
    Regression test: a broken part whose cleanup was skipped by the read-only pre-lease
    startup load must not livelock leadership acquisition.

    Under `leader_election`, the startup part loaders run before the lease is acquired
    and therefore load read-only (only the lease-holding leader may mutate shared
    storage), so a broken part is left in place under its active name instead of being
    detached. The takeover scan (`loadNewlyAppearedParts` with `strict_takeover`) then
    rediscovers it; if it aborted the takeover unconditionally, every heartbeat retry
    would hit the same part and the table would stay read-only forever. The new leader
    must instead replay the skipped cleanup: detach the broken part as
    `broken-on-start`, keep the intact parts, and enable writes.
    """
    ensure_node_up(node1)
    table = "test_broken_takeover"
    node1.query(
        f"""
        CREATE TABLE {table} UUID '{SHARED_UUID_BROKEN}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )
    try:
        wait_for_leader([node1], table_name=table)

        # Two separate parts; merges are stopped so the part we corrupt survives as-is
        # until the server is stopped (`STOP MERGES` does not persist across restarts,
        # but by then the part is already corrupted and skipped by loading).
        node1.query(f"SYSTEM STOP MERGES {table}")
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        node1.query(f"INSERT INTO {table} VALUES (4), (5)")

        part_name = node1.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND rows = 2"
        ).strip()
        assert part_name, "Could not find the two-row part to corrupt"

        node1.stop_clickhouse()

        # Corrupt the part on shared storage while the server is down, so the next
        # startup's pre-lease part loading classifies it as broken.
        corrupt_part_on_storage(
            SHARED_UUID_BROKEN,
            part_name,
            b"broken by test_broken_part_detached_on_takeover",
        )

        node1.start_clickhouse()

        # Without the takeover-time cleanup this times out: every heartbeat rediscovers
        # the broken part, aborts the takeover, and the table stays read-only.
        wait_for_leader([node1], table_name=table)

        # The intact part survived and the corrupted one is out of the active set ...
        assert (
            node1.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            == "1\n2\n3"
        )

        # ... and was detached rather than silently dropped.
        detached = node1.query(
            f"SELECT name FROM system.detached_parts WHERE database = currentDatabase()"
            f" AND table = '{table}'"
        ).strip()
        assert "broken-on-start" in detached, (
            f"Expected a broken-on-start detached part, got: {detached!r}"
        )
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_TXN_DDL = "12345678-abcd-abcd-abcd-12345678ab10"


def test_transactional_partition_ddl_rejected_under_leader_election(started_cluster):
    """
    Regression for the transactional admission check on partition DDL: on a table with
    `leader_election` the final `COMMIT TRANSACTION` is not fenced by the leadership lease, so
    partition commands must be rejected up front (`NOT_IMPLEMENTED`) when they run inside an
    explicit transaction, instead of failing deep inside version-metadata writes or, worse,
    letting a leader that lost its lease finalize the operation after failover.

    Commands whose target table is the `leader_election` table are already rejected by the
    interpreter (`supportsTransactions` is false on `plain_rewritable`), even with
    `throw_on_unsupported_query_inside_transaction = 0`. The interesting path is
    `MOVE PARTITION TO TABLE` from a plain source into a `leader_election` destination: the
    interpreter checks only the source table, so the destination-side storage check added in
    `movePartitionToTable` is what rejects it.
    """
    ensure_node_up(node1)
    table = "test_txn_ddl"
    plain = "test_txn_ddl_plain"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_TXN_DDL}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")

        node1.query(
            f"CREATE TABLE {plain} (x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"
        )
        node1.query(f"INSERT INTO {plain} VALUES (5), (6)")

        # Detach a partition non-transactionally so the transactional ATTACH below would have
        # something to publish if it were (incorrectly) admitted.
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2

        rejected = [
            # Interpreter-level rejection: the target table does not support transactions.
            (f"ALTER TABLE {table} ATTACH PARTITION 1", "does not support transactions"),
            (f"ALTER TABLE {table} ATTACH PARTITION 1 FROM {plain}", "does not support transactions"),
            (f"ALTER TABLE {table} REPLACE PARTITION 1 FROM {plain}", "does not support transactions"),
            (f"ALTER TABLE {table} MOVE PARTITION 0 TO TABLE {plain}", "does not support transactions"),
            # Destination-side storage rejection: the plain source passes the interpreter check,
            # so only the check inside `movePartitionToTable` fences the destination.
            (
                f"ALTER TABLE {plain} MOVE PARTITION 1 TO TABLE {table}",
                "not supported for tables with the leader_election setting",
            ),
        ]
        for ddl, expected in rejected:
            error = node1.query_and_get_error(
                f"BEGIN TRANSACTION; {ddl}; COMMIT;",
                settings={"throw_on_unsupported_query_inside_transaction": 0},
            )
            assert "NOT_IMPLEMENTED" in error and expected in error, (
                f"{ddl} inside a transaction must be rejected at admission, got: {error!r}"
            )

        # Nothing was published or moved by the rejected commands.
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        assert int(node1.query(f"SELECT count() FROM {plain}").strip()) == 2

        # Outside a transaction the same commands are admitted.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
    finally:
        for t in (table, plain):
            try:
                node1.query(f"DROP TABLE IF EXISTS {t} SYNC")
            except Exception:
                pass


SHARED_UUID_DDL_CLEANUP_MID = "12345678-abcd-abcd-abcd-12345678ab11"


def test_cleanup_stops_when_lease_goes_stale_mid_sequence(started_cluster):
    """
    Regression for the second freshness check inside the post-DDL cleanup: the lease may still be
    fresh when the cleanup sequence starts but go stale inside `clearOldMutations` /
    `clearOldPartsFromFilesystem`. `clearEmptyParts` must then be skipped — else the stale node
    would outdate the just-committed covering empty parts while the covered parts remain on disk,
    letting the dropped data reappear later (e.g. if this node reacquires the lease and deletes
    the empty parts, or crashes mid-cleanup).

    The `merge_tree_leader_election_stale_lease_before_clear_empty` failpoint simulates exactly
    that: the first check passes, the helpers run, and staleness is detected only before
    `clearEmptyParts`. The DDL itself succeeds, and the covering empty parts must stay active.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_before_clear_empty"
    table = "test_ddl_cleanup_mid_sequence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DDL_CLEANUP_MID}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, old_parts_lifetime = 1,
                     cleanup_delay_period = 60, cleanup_delay_period_random_add = 0
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # The DDL succeeds: the first freshness check passes and the empty parts commit.
            node1.query(f"TRUNCATE TABLE {table}")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

            # But `clearEmptyParts` must have been skipped: the covering empty parts stay active
            # instead of being outdated by a node whose lease went stale mid-cleanup.
            active_empty = int(
                node1.query(
                    f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                    f" AND table = '{table}' AND active AND rows = 0"
                ).strip()
            )
            assert active_empty > 0, (
                "The covering empty parts were dropped despite the lease going stale mid-cleanup"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The table stays truncated after the lease is fresh again.
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DETACH_FENCE = "12345678-abcd-abcd-abcd-12345678ab12"


def test_detach_rejected_before_writing_detached_copy(started_cluster):
    """
    Regression for the epoch fence on `DETACH PART` / `DETACH PARTITION`: a stale leader must be
    rejected at the empty-part publish, and nothing of the rejected command may stay behind on the
    shared storage. The detached copy is written from the parts the commit reports as removed, so
    a command rejected at the fence never reaches `clonePartsToDetached` — otherwise a later
    `ATTACH PARTITION` could re-import data from a DDL that supposedly failed, and every retry
    would add another `_tryN` directory next to the orphan.

    The `merge_tree_leader_election_stale_epoch_before_commit` failpoint presents a stale
    admission epoch, so the `DETACH` must fail with no detached copy created.

    The `merge_tree_leader_election_stale_epoch_before_detached_clone` failpoint presents a stale
    epoch only after the covering parts are committed, i.e. to `clonePartsToDetached`: the removal
    stands, but no copy may be written into the shared `detached/` namespace.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    clone_failpoint = "merge_tree_leader_election_stale_epoch_before_detached_clone"
    table = "test_detach_epoch_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DETACH_FENCE}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "DETACH PARTITION was rejected but the parts were still hidden"
            )
            detached = int(
                node1.query(
                    f"SELECT count() FROM system.detached_parts"
                    f" WHERE database = currentDatabase() AND table = '{table}'"
                ).strip()
            )
            assert detached == 0, (
                "The rejected DETACH left a detached copy behind on shared storage"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared the same DETACH succeeds and creates the detached copy.
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        detached = int(
            node1.query(
                f"SELECT count() FROM system.detached_parts"
                f" WHERE database = currentDatabase() AND table = '{table}'"
            ).strip()
        )
        assert detached > 0

        # Leadership lost after the covering parts were committed: the removal stands, but the
        # node must not write into the shared `detached/` namespace as a follower anymore.
        node1.query(f"SYSTEM ENABLE FAILPOINT {clone_failpoint}")
        try:
            with pytest.raises(Exception, match="not copied to `detached/`"):
                node1.query(f"ALTER TABLE {table} DETACH PARTITION 0")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {clone_failpoint}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
        detached_after = int(
            node1.query(
                f"SELECT count() FROM system.detached_parts"
                f" WHERE database = currentDatabase() AND table = '{table}'"
            ).strip()
        )
        assert detached_after == detached, (
            "A node that lost leadership after the commit still wrote a detached copy"
        )
    finally:
        for fp in (failpoint, clone_failpoint):
            try:
                node1.query(f"SYSTEM DISABLE FAILPOINT {fp}")
            except Exception:
                pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_TAKEOVER_SCAN = "12345678-abcd-abcd-abcd-12345678ab13"


def test_takeover_scan_aborts_on_stale_lease_before_cleanup(started_cluster):
    """
    Regression for the lease fence inside the strict takeover scan: the replayed cleanup of a
    broken part (`renameToDetached` in `loadNewlyAppearedParts` with `strict_takeover`) runs on
    the heartbeat thread, which cannot renew the lease meanwhile, so scanning/loading earlier
    parts can outlast `leader_election_session_timeout`. A stale leader must abort the takeover
    before mutating shared storage instead of detaching/removing parts another node may already
    own.

    The `merge_tree_leader_election_stale_lease_during_takeover_scan` failpoint simulates
    exactly that: the lease check right before the replayed detach/remove reports stale. The
    takeover must fail (the table stays read-only) and the broken part must stay untouched
    under its active name; once the failpoint is cleared, the next takeover attempt must
    detach it and enable writes.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    failpoint = "merge_tree_leader_election_stale_lease_during_takeover_scan"
    table = "test_takeover_scan_fence"
    node1.query(
        f"""
        CREATE TABLE {table} UUID '{SHARED_UUID_TAKEOVER_SCAN}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )
    try:
        wait_for_leader([node1], table_name=table)

        # Two separate parts; merges are stopped so the part we corrupt survives as-is.
        node1.query(f"SYSTEM STOP MERGES {table}")
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        node1.query(f"INSERT INTO {table} VALUES (4), (5)")

        part_name = node1.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND rows = 2"
        ).strip()
        assert part_name, "Could not find the two-row part to corrupt"

        # Release the table on node1 so node2 can take over the lease.
        node1.query(f"DETACH TABLE {table} PERMANENTLY")

        # Corrupt the part on shared storage, so node2's read-only pre-lease loading skips it
        # and its takeover scan is the first point that would detach it.
        corrupt_part_on_storage(
            SHARED_UUID_TAKEOVER_SCAN,
            part_name,
            b"broken by test_takeover_scan_aborts_on_stale_lease_before_cleanup",
        )

        # Enable the failpoint BEFORE the table exists on node2, so every takeover attempt
        # observes a stale lease at the cleanup fence — no race with the election task.
        node2.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            node2.query(
                f"""
                ATTACH TABLE {table} UUID '{SHARED_UUID_TAKEOVER_SCAN}' (x UInt64)
                ENGINE = MergeTree ORDER BY x
                SETTINGS {TABLE_SETTINGS}
                """
            )

            # Every takeover attempt must abort at the fence: the table stays read-only and
            # reads keep working (the broken part is simply not loaded).
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                assert not is_leader(node2, table_name=table), (
                    "node2 enabled writes despite the stale lease at the takeover-scan fence"
                )
                assert (
                    node2.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
                    == "1\n2\n3"
                )
                time.sleep(2)

            # The aborted takeovers must not have mutated shared storage: no detached copy,
            # and the broken part still sits under its active name.
            detached = node2.query(
                f"SELECT name FROM system.detached_parts WHERE database = currentDatabase()"
                f" AND table = '{table}'"
            ).strip()
            assert detached == "", (
                f"The aborted takeover still detached parts on shared storage: {detached!r}"
            )
            assert find_part_object_key_prefix(SHARED_UUID_TAKEOVER_SCAN, part_name), (
                "The aborted takeover removed or renamed the broken part on shared storage"
            )
        finally:
            node2.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared, the next takeover attempt replays the skipped cleanup:
        # the broken part is detached and writes are enabled.
        wait_for_leader([node2], table_name=table)
        assert (
            node2.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            == "1\n2\n3"
        )
        detached = node2.query(
            f"SELECT name FROM system.detached_parts WHERE database = currentDatabase()"
            f" AND table = '{table}'"
        ).strip()
        assert "broken-on-start" in detached, (
            f"Expected a broken-on-start detached part, got: {detached!r}"
        )
    finally:
        try:
            node2.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node2.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DETACHED_DDL = "12345678-abcd-abcd-abcd-12345678ab14"


def test_detached_ddl_rejected_on_stale_lease(started_cluster):
    """
    Regression for per-operation lease fencing inside the detached-namespace helpers: the
    dispatcher-level admission check in `alterPartition` only fences command entry, but
    `DROP DETACHED` deletes shared `detached/` directories and `ATTACH PARTITION` renames them
    (`attaching_`/`ignored_`/`inactive_`) and strips `txn_version.txt*` BEFORE the commit-time
    epoch fence. A node whose lease goes stale mid-command must stop mutating the shared
    `detached/` namespace and roll temporary renames back.

    The `merge_tree_leader_election_stale_lease_detached_ddl` failpoint makes the per-operation
    lease check report a stale lease, so both commands must fail leaving the detached set intact.
    The `merge_tree_leader_election_stale_lease_mid_detached_rename` failpoint does the same after
    the first directory of the batch was already renamed.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_detached_ddl"
    mid_rename_failpoint = "merge_tree_leader_election_stale_lease_mid_detached_rename"
    table = "test_detached_ddl_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DETACHED_DDL}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        # Two parts in partition 1, so that its detached renames are a batch of two.
        node1.query(f"SYSTEM STOP MERGES {table}")
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        node1.query(f"INSERT INTO {table} VALUES (5)")
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2

        def detached_names():
            return sorted(
                node1.query(
                    f"SELECT name FROM system.detached_parts"
                    f" WHERE database = currentDatabase() AND table = '{table}'"
                )
                .strip()
                .splitlines()
            )

        detached_before = detached_names()
        assert detached_before, "DETACH PARTITION did not produce detached parts"

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="possibly stale leader"):
                node1.query(
                    f"ALTER TABLE {table} DROP DETACHED PARTITION 1",
                    settings={"allow_drop_detached": 1},
                )
            assert detached_names() == detached_before, (
                "The rejected DROP DETACHED did not leave the detached set intact"
                " (a temporary deleting_ rename was not rolled back, or a directory was deleted)"
            )

            with pytest.raises(Exception, match="possibly stale leader"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            assert detached_names() == detached_before, (
                "The rejected ATTACH did not leave the detached set intact"
                " (a temporary attaching_ rename was not rolled back)"
            )
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The lease goes stale after the first directory of the batch was renamed: the fence
        # before each rename stops the batch, and the rename already done is rolled back.
        node1.query(f"SYSTEM ENABLE FAILPOINT {mid_rename_failpoint}")
        try:
            with pytest.raises(Exception, match="middle of renaming detached part directories"):
                node1.query(
                    f"ALTER TABLE {table} DROP DETACHED PARTITION 1",
                    settings={"allow_drop_detached": 1},
                )
            assert detached_names() == detached_before

            with pytest.raises(Exception, match="middle of renaming detached part directories"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            assert detached_names() == detached_before
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {mid_rename_failpoint}")

        # With the failpoints cleared the same commands succeed.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 5
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        node1.query(
            f"ALTER TABLE {table} DROP DETACHED PARTITION 1",
            settings={"allow_drop_detached": 1},
        )
        assert detached_names() == []
    finally:
        for fp in (failpoint, mid_rename_failpoint):
            try:
                node1.query(f"SYSTEM DISABLE FAILPOINT {fp}")
            except Exception:
                pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_MID_BATCH_RENAME = "12345678-abcd-abcd-abcd-12345678ab15"


def test_batch_publish_undone_when_lease_goes_stale_mid_rename(started_cluster):
    """
    Regression for the per-rename fence inside `MergeTreeData::Transaction::renameParts`:
    partition DDL and `MOVE PARTITION TO TABLE` publish a whole BATCH of parts, one rename at a
    time. Fencing only the start of the batch is not enough — if the lease expires after the
    first rename, the remaining parts are still published under their persistent names and only
    `commit` notices, by which time the batch can no longer be undone. A new leader would then
    load the covering empty parts of a `TRUNCATE` that failed, and the data would silently
    disappear.

    The `merge_tree_leader_election_stale_lease_mid_batch_rename` failpoint rejects the batch
    exactly after its first part has been published, so the undo of the already published
    renames is exercised. Reloading the table from shared storage afterwards must still see all
    the data: nothing of the aborted `TRUNCATE` may be left under a persistent name.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_batch_rename"
    table = "test_mid_batch_rename_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_MID_BATCH_RENAME}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        # Two partitions, so `TRUNCATE` publishes a batch of two covering empty parts.
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="middle of publishing a batch"):
                node1.query(f"TRUNCATE TABLE {table}")

            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "TRUNCATE was rejected but part of the batch still took effect"
            )
            active_empty = int(
                node1.query(
                    f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                    f" AND table = '{table}' AND active AND rows = 0"
                ).strip()
            )
            assert active_empty == 0, (
                "A covering empty part of the aborted TRUNCATE stayed active"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload the part set from shared storage. If the first rename of the
        # aborted batch had not been undone, the covering empty part would be picked up here and
        # would outdate the data of its partition.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
            "A covering empty part of the aborted TRUNCATE was left on shared storage"
        )

        # With the failpoint cleared the same DDL succeeds.
        node1.query(f"TRUNCATE TABLE {table}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DETACHED_EPOCH = "12345678-abcd-abcd-abcd-12345678ab16"


def test_detached_ddl_rejected_on_stale_epoch(started_cluster):
    """
    Regression for epoch fencing (not just lease freshness) of the permanent `detached/`
    mutations. `DROP DETACHED` deletes shared directories and `ATTACH PARTITION` renames them
    (`ignored_`/`inactive_`) and strips `txn_version.txt*` before the commit-time epoch fence.
    Checking only `mayMutateSharedStorage()` there is not enough: a node that lost leadership and
    reacquired it as a NEW epoch has a fresh lease again, so the freshness check passes, the
    permanent detached-namespace changes are made, and only the later publish fence rejects the
    command — leaving the next leader with a detached set the operator never asked to change.

    The `merge_tree_leader_election_stale_epoch_before_commit` failpoint presents a stale
    admission epoch while the lease itself stays fresh, so it exercises exactly this window: both
    commands must be rejected with the epoch error and leave the detached set byte-identical.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    table = "test_detached_epoch_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DETACHED_EPOCH}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2

        def detached_names():
            return sorted(
                node1.query(
                    f"SELECT name FROM system.detached_parts"
                    f" WHERE database = currentDatabase() AND table = '{table}'"
                )
                .strip()
                .splitlines()
            )

        detached_before = detached_names()
        assert detached_before, "DETACH PARTITION did not produce detached parts"

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(
                    f"ALTER TABLE {table} DROP DETACHED PARTITION 1",
                    settings={"allow_drop_detached": 1},
                )
            assert detached_names() == detached_before, (
                "DROP DETACHED was admitted under an older leadership epoch and still deleted"
                " directories of the shared detached namespace"
            )

            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            assert detached_names() == detached_before, (
                "ATTACH PARTITION was admitted under an older leadership epoch and still"
                " renamed directories of the shared detached namespace"
            )
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared the same commands succeed on the current epoch.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        node1.query(
            f"ALTER TABLE {table} DROP DETACHED PARTITION 1",
            settings={"allow_drop_detached": 1},
        )
        assert detached_names() == []
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_ATTACH_FROM_BATCH = "12345678-abcd-abcd-abcd-12345678ab18"


def test_attach_partition_from_undone_when_lease_goes_stale_mid_rename(started_cluster):
    """
    Regression for the per-rename fence in `ATTACH`/`REPLACE PARTITION FROM`
    (`StorageMergeTree::replacePartitionFrom`): unlike the other partition commands, it used to
    publish every cloned part with `rename_in_transaction = false`, i.e. rename it to its
    persistent name immediately inside the loop, with the epoch fence checked only once before
    the loop. A lease lost after the first rename therefore left already published parts under
    persistent names, and the rollback of the rejected command could not take them back: it only
    sets `creation_csn = RolledBackCSN` in memory, which is deliberately not persisted, while
    `cloneAndLoadDataPart` had already written the non-transactional creation metadata on disk.
    The next leader would then load parts of a command that returned an exception to the client.

    The command now publishes through `Transaction::renameParts` with the fence armed, so the
    `merge_tree_leader_election_stale_lease_mid_batch_rename` failpoint (which rejects the batch
    right after its first part was published) must leave nothing behind — even after the part set
    is reloaded from shared storage.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_batch_rename"
    table = "test_attach_from_batch_fence"
    plain = "test_attach_from_batch_fence_src"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_ATTACH_FROM_BATCH}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")

        # The source is a plain table on another disk; two inserts into the same partition give
        # the batch of two parts that the fence has to publish one rename at a time.
        node1.query(
            f"CREATE TABLE {plain} (x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"
            " SETTINGS index_granularity = 8192"
        )
        node1.query(f"INSERT INTO {plain} VALUES (11)")
        node1.query(f"INSERT INTO {plain} VALUES (13)")
        assert int(node1.query(f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                               f" AND table = '{plain}' AND active").strip()) == 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="middle of publishing a batch"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1 FROM {plain}")
            # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2, (
                "ATTACH PARTITION FROM was rejected but part of the batch still took effect"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload the part set from shared storage. A part of the aborted
        # command left under its persistent name would be picked up here.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2, (
            "A part of the aborted ATTACH PARTITION FROM was left on shared storage"
        )

        # With the failpoint cleared the same command succeeds and publishes the whole batch.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1 FROM {plain}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        for name in (table, plain):
            try:
                node1.query(f"DROP TABLE IF EXISTS {name} SYNC")
            except Exception:
                pass


SHARED_UUID_ATTACH_DETACHED_BATCH = "12345678-abcd-abcd-abcd-12345678ab19"


def test_attach_partition_from_detached_undone_when_lease_goes_stale_mid_rename(started_cluster):
    """
    Regression for the per-rename fence in `ATTACH PARTITION` from the detached namespace
    (`StorageMergeTree::attachPartition`): it used to publish every loaded part through its own
    transaction, committing it immediately, with the epoch fence checked once per part. A lease
    lost after the first part committed left the command partially applied: the earlier parts
    stayed visible (and their detached sources consumed) even though the command returned an
    exception to the client.

    The command now stages the whole batch in a single transaction and publishes it through
    `Transaction::renameParts` with the fence armed, so the
    `merge_tree_leader_election_stale_lease_mid_batch_rename` failpoint (which rejects the batch
    right after its first part was published) must leave the table AND the detached namespace
    exactly as they were.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_batch_rename"
    table = "test_attach_detached_batch_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_ATTACH_DETACHED_BATCH}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        # Two parts in partition 1, then detach them: the ATTACH below is a batch of two.
        node1.query(f"INSERT INTO {table} VALUES (11)")
        node1.query(f"INSERT INTO {table} VALUES (13)")
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

        def detached_names():
            return sorted(
                node1.query(
                    f"SELECT name FROM system.detached_parts"
                    f" WHERE database = currentDatabase() AND table = '{table}'"
                )
                .strip()
                .splitlines()
            )

        detached_before = detached_names()
        assert len(detached_before) == 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="middle of publishing a batch"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
                "ATTACH PARTITION was rejected but part of the batch still took effect"
            )
            assert detached_names() == detached_before, (
                "A rejected ATTACH PARTITION consumed part of the detached namespace"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload the part set from shared storage. A part of the aborted
        # command left under its persistent name would be picked up here.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
            "A part of the aborted ATTACH PARTITION was left on shared storage"
        )

        # With the failpoint cleared the same command succeeds and publishes the whole batch.
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        assert detached_names() == []
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_MID_CLEANUP = "12345678-abcd-abcd-abcd-12345678ab20"


def test_cleanup_stops_when_lease_goes_stale_mid_removal(started_cluster):
    """
    Regression for the per-part freshness re-check in the filesystem cleanup
    (`clearPartsFromFilesystemImplMaybeInParallel`): the lease used to be checked once before
    handing the whole batch to the removal loops, so a lease that expired after the first few
    deletions let the stale leader keep deleting the tail of the batch from shared storage.

    The `merge_tree_leader_election_stale_lease_mid_cleanup` failpoint simulates the lease going
    stale right after the first part of the batch was removed: the removal must stop there and
    the remaining parts must be rolled back to the `Outdated` state (left to the current leader)
    instead of being deleted.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_cleanup"
    table = "test_mid_cleanup_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_MID_CLEANUP}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}, old_parts_lifetime = 0,
                merge_tree_clear_old_parts_interval_seconds = 60
            """
        )
        wait_for_leader([node1], table_name=table)

        # Two parts in partition 1: `DROP PARTITION` marks both for immediate removal, so the
        # synchronous post-DDL cleanup gets a batch of two.
        node1.query(f"INSERT INTO {table} VALUES (11)")
        node1.query(f"INSERT INTO {table} VALUES (13)")

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # The DDL succeeds — the cleanup after it is best-effort — but its synchronous
            # cleanup must stop after the first removal and roll the rest back to Outdated.
            node1.query(f"ALTER TABLE {table} DROP PARTITION 1")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

            assert node1.contains_in_log(
                "Simulated leadership loss in the middle of removing a batch of old parts"
            ), "The per-part freshness re-check never fired inside the removal batch"
            assert node1.contains_in_log(
                f"{SHARED_UUID_MID_CLEANUP}.*Failed to remove all parts, all count 2, removed 1"
            ), "The removal batch was not stopped after the first part"
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # With the failpoint cleared the rolled-back parts are removed by a later pass.
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DETACHED_MUTATION = "12345678-abcd-abcd-abcd-12345678ab21"


def test_attach_partition_undoes_detached_changes_when_lease_goes_stale(started_cluster):
    """
    Regression for the rollback journal of the shared `detached/` namespace
    (`MergeTreeData::DetachedNamespaceRollback`): `ATTACH PARTITION` permanently renames
    directories to `ignored_` / `inactive_` and strips `txn_version.txt*` from the parts it is
    about to attach, all of it before the batch is published. Those changes are not staged in
    `PartsTemporaryRename`, so a lease that went stale in the middle of them used to leave the
    detached namespace altered by a command that returned an exception to the client.

    The `merge_tree_leader_election_stale_lease_mid_detached_mutation` failpoint rejects the
    command right after its first permanent change to `detached/`, so the journal must restore
    everything it recorded.

    A recordable change needs a detached part that is *covered* by another detached part (the
    `inactive_` rename): `txn_version.txt` never exists on these tables (the disks accepted by
    `leader_election` do not support transactions, so non-transactional version metadata is
    never persisted). A covered pair is built by detaching a merged part 1_a_b_1 and restarting
    the server: the restart resets the block-number counter to the maximum among *committed*
    parts (detached ones do not count), so the next insert into the partition reuses block `a`
    and produces 1_a_a_0, which 1_a_b_1 covers once both sit in `detached/`.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_detached_mutation"
    recording_failpoint = "merge_tree_leader_election_fail_recording_detached_change"
    table = "test_detached_mutation_rollback"
    try:
        # `old_parts_lifetime = 0`: the source parts of the merge below must be gone from the
        # working set before the restart, or they would keep the block-number counter past the
        # detached merged part's range.
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DETACHED_MUTATION}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}, old_parts_lifetime = 0
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (11)")
        node1.query(f"INSERT INTO {table} VALUES (13)")
        node1.query(f"OPTIMIZE TABLE {table} PARTITION 1 FINAL")
        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")

        def detached_names():
            return sorted(
                node1.query(
                    f"SELECT name FROM system.detached_parts"
                    f" WHERE database = currentDatabase() AND table = '{table}'"
                )
                .strip()
                .splitlines()
            )

        detached_merged = detached_names()
        assert len(detached_merged) == 1 and not detached_merged[0].endswith("_0"), (
            f"Expected a single merged detached part, got {detached_merged}"
        )

        # Wait for the merge's source parts to be removed, then restart: the freshly started
        # server initializes the block-number counter from the parts that are still committed.
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            inactive = int(
                node1.query(
                    f"SELECT count() FROM system.parts"
                    f" WHERE database = currentDatabase() AND table = '{table}' AND NOT active"
                ).strip()
            )
            if inactive == 0:
                break
            time.sleep(0.5)
        assert inactive == 0, "Outdated parts were not cleaned up before the restart"

        node1.stop_clickhouse()
        node1.start_clickhouse()
        ensure_node_up(node1)

        # Retry the insert directly (instead of `wait_for_leader`, whose probe inserts would
        # consume the block number the covered part must reuse) until leadership is re-acquired.
        deadline = time.monotonic() + 60
        while True:
            try:
                node1.query(f"INSERT INTO {table} VALUES (15)")
                break
            except Exception:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)

        node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
        detached_before = detached_names()
        assert len(detached_before) == 2, f"Expected two detached parts, got {detached_before}"

        def block_range(name):
            parts = name.split("_")
            return int(parts[1]), int(parts[2])

        covered = [n for n in detached_before if n != detached_merged[0]]
        assert len(covered) == 1
        merged_min, merged_max = block_range(detached_merged[0])
        covered_min, covered_max = block_range(covered[0])
        assert merged_min <= covered_min and covered_max <= merged_max, (
            f"The new part {covered[0]} is not covered by {detached_merged[0]};"
            f" the restart did not reset the block-number counter as expected"
        )

        # A failure to record the first change (e.g. an allocation that fails while the undo record
        # is prepared) must leave `detached/` as it was: the record and its slot in the journal are
        # prepared before the directory is moved. The failpoint fires once.
        node1.query(f"SYSTEM ENABLE FAILPOINT {recording_failpoint}")
        with pytest.raises(Exception, match="Injected failure while recording a change of the detached namespace"):
            node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
        assert detached_names() == detached_before, (
            "A change of the detached namespace was made although recording it failed"
        )

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # The covered part gets its permanent `inactive_` rename first, arming the journal;
            # the fence in front of the next permanent change then rejects the command.
            with pytest.raises(Exception, match="middle of changing the detached namespace"):
                node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
            # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
                "ATTACH PARTITION was rejected but part of the batch still took effect"
            )
            assert detached_names() == detached_before, (
                "A rejected ATTACH PARTITION consumed part of the detached namespace"
            )
            assert node1.contains_in_log(
                "Renaming detached directory .* back to .* after a rejected command"
            ), "The inactive_ rename of the covered detached part was not undone"
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The restored detached parts are still attachable: the merged part carries the rows,
        # the covered part is shelved as `inactive_` (this time for good).
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        assert detached_names() == ["inactive_" + covered[0]]
    finally:
        for name in (failpoint, recording_failpoint):
            try:
                node1.query(f"SYSTEM DISABLE FAILPOINT {name}")
            except Exception:
                pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


def test_move_partition_to_disk_rejected_on_stale_leadership_epoch(started_cluster):
    """`MOVE PARTITION TO DISK` must fence its publish to the admission epoch."""
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    table = "test_move_disk_epoch_fence"
    uuid = "12345678-abcd-abcd-abcd-12345678ab24"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{uuid}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Leadership epoch"):
                node1.query(f"ALTER TABLE {table} MOVE PARTITION 1 TO DISK 's3_move'")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 2
        assert node1.query(
            f"SELECT disk_name FROM system.parts WHERE database = currentDatabase() AND table = '{table}' AND active AND partition = '1'"
        ).strip() == "s3"
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_MOVE_SRC = "12345678-abcd-abcd-abcd-12345678ab22"
SHARED_UUID_MOVE_DEST = "12345678-abcd-abcd-abcd-12345678ab23"


def test_move_partition_dest_publish_undone_when_source_publish_fails(started_cluster):
    """
    Regression for the cross-transaction window of `MOVE PARTITION TO TABLE`: the command
    publishes through TWO transactions — the destination parts first, then the source-side
    covering empty parts. Each `renameParts` batch undoes its own renames when it fails in the
    middle, but when the destination batch has already fully published and the SOURCE side then
    fails, that completed batch used to stay visible under persistent names on shared storage:
    `rollbackPartsToTemporaryState` does not move directories back, and a "temporary" part whose
    directory no longer starts with `tmp` is never deleted. After a failover the next leader of
    the destination table would load parts from a command that returned an exception.

    The `merge_tree_leader_election_stale_lease_between_move_publishes` failpoint aborts the
    command exactly in that window, and `Transaction::undoPublishedRenames` must rename the
    published destination parts back to their temporary directories (where the regular rollback
    then deletes them).
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_between_move_publishes"
    src = "test_move_publish_src"
    dest = "test_move_publish_dest"
    try:
        for table, uuid in ((src, SHARED_UUID_MOVE_SRC), (dest, SHARED_UUID_MOVE_DEST)):
            node1.query(
                f"""
                CREATE TABLE {table} UUID '{uuid}' (x UInt64)
                ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
                SETTINGS {TABLE_SETTINGS}
                """
            )
            wait_for_leader([node1], table_name=table)

        # Two parts in the moved partition, so the destination publishes a batch of two.
        node1.query(f"INSERT INTO {src} VALUES (11)")
        node1.query(f"INSERT INTO {src} VALUES (13)")

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="between the two publishes"):
                node1.query(f"ALTER TABLE {src} MOVE PARTITION 1 TO TABLE {dest}")

            # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
            assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 2, (
                "MOVE PARTITION was rejected but the source lost rows"
            )
            assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 0, (
                "MOVE PARTITION was rejected but rows are visible on the destination"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload both part sets from shared storage. If the published
        # destination parts had not been renamed back and deleted, they would be picked up here.
        for table in (src, dest):
            node1.query(f"DETACH TABLE {table}")
            node1.query(f"ATTACH TABLE {table}")
            wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 2, (
            "The aborted MOVE PARTITION corrupted the source on shared storage"
        )
        assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 0, (
            "A published destination part of the aborted MOVE PARTITION was left on shared storage"
        )

        # With the failpoint cleared the same command succeeds.
        node1.query(f"ALTER TABLE {src} MOVE PARTITION 1 TO TABLE {dest}")
        assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 0
        assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 2
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        for table in (src, dest):
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_COMMIT_UNDO = "12345678-abcd-abcd-abcd-12345678ab53"


def test_insert_publish_undone_when_lease_goes_stale_before_commit(started_cluster):
    """
    Regression for the commit-time publish fence of `MergeTreeData::Transaction::commit`: the
    insert/merge/mutation paths rename the part to its persistent name BEFORE `commit`
    (`rename_in_transaction = false`), so a lease lost — or lost and reacquired — between the
    rename and the commit used to leave the part on shared storage while the client got an
    exception; the next leader would then load and activate a part of a failed `INSERT`. With
    the fence armed, `commit` re-checks the admission epoch and renames the published part back
    to its temporary directory when the check fails.

    The `merge_tree_leader_election_stale_lease_before_commit` failpoint deterministically fails
    the commit-time check after the publishing rename has happened, so the undo is exercised.
    Reloading the table from shared storage afterwards must not see the rejected part.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_before_commit"
    table = "test_commit_undo_fence"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_COMMIT_UNDO)
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="between the publishing renames and the commit"):
                node1.query(f"INSERT INTO {table} VALUES (10)")

            assert (
                int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3
            ), "The rejected INSERT still took effect locally"
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload the part set from shared storage. If the publishing rename
        # of the rejected INSERT had not been undone, the part would be picked up here.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3, (
            "A part of the rejected INSERT was left on shared storage"
        )

        # With the failpoint cleared the same INSERT succeeds and becomes visible.
        node1.query(f"INSERT INTO {table} VALUES (10)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_REPLACE_RETIRE = "12345678-abcd-abcd-abcd-12345678ab25"


def test_replace_partition_old_parts_retired_durably(started_cluster):
    """
    Regression for the unfenced second phase of `REPLACE PARTITION FROM`
    (`StorageMergeTree::replacePartitionFrom`): the cloned parts were published through the fenced
    transaction, but the old destination partition was then retired via
    `removePartsInRangeFromWorkingSet`, which records the removal only in local memory — the
    non-transactional removal metadata write is deferred or skipped on these disks, so nothing on
    shared storage said the old parts were gone. Reloading the part set (restart, failover) before
    the lazy cleanup deleted the directories resurrected the replaced partition alongside the
    replacement, and a lease flip right after `transaction.commit` left the command reported as
    successful with the old partition still fully in place.

    The retirement is now published as covering empty parts in the SAME fenced transaction as the
    cloned parts, so it is (a) durable on shared storage and (b) undone together with the cloned
    parts when the lease goes stale in the middle of the batch.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_batch_rename"
    table = "test_replace_retire"
    plain = "test_replace_retire_src"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_REPLACE_RETIRE}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")

        # Unlike ATTACH, REPLACE clones on the same disk, so the source must be on the same
        # storage policy (a regular table there, without `leader_election`).
        node1.query(
            f"CREATE TABLE {plain} (x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"
            " SETTINGS storage_policy = 's3'"
        )
        node1.query(f"INSERT INTO {plain} VALUES (11)")
        node1.query(f"INSERT INTO {plain} VALUES (13)")

        # A lease lost in the middle of the publish batch must undo BOTH halves of the command:
        # the cloned parts and the covering empty parts that retire the old partition.
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="middle of publishing a batch"):
                node1.query(f"ALTER TABLE {table} REPLACE PARTITION 1 FROM {plain}")
            assert node1.query(
                f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
            ).split() == ["1", "3"], (
                "REPLACE PARTITION was rejected but the destination partition changed"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # Reload the part set from shared storage: nothing of the rejected command may survive.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert node1.query(
            f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
        ).split() == ["1", "3"], (
            "A part of the rejected REPLACE PARTITION was left on shared storage"
        )

        # With the failpoint cleared the same command succeeds and replaces the partition.
        node1.query(f"ALTER TABLE {table} REPLACE PARTITION 1 FROM {plain}")
        assert node1.query(
            f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
        ).split() == ["11", "13"]

        # The decisive check: reload the part set from shared storage. Before the fix the removal
        # of the old parts existed only in this server's memory, so the replaced partition
        # resurrected here and the query returned 1, 3, 11, 13.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        assert node1.query(
            f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
        ).split() == ["11", "13"], (
            "The replaced partition resurrected after reloading from shared storage"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        for name in (table, plain):
            try:
                node1.query(f"DROP TABLE IF EXISTS {name} SYNC")
            except Exception:
                pass


SHARED_UUID_CLEAR_EMPTY_MID_LOOP = "12345678-abcd-abcd-abcd-12345678ab26"


def test_clear_empty_parts_stops_when_lease_goes_stale_mid_loop(started_cluster):
    """
    Regression for the per-part freshness re-check inside `clearEmptyParts` (and
    `clearUnusedPatchParts`): the lease used to be checked only before entering the helper, so a
    lease that expired after the first empty part was dropped let the stale leader keep
    persisting removal metadata and dedup-log `DROP` records for the rest of the list while the
    new leader already owned the shared storage.

    The `merge_tree_leader_election_stale_lease_mid_clear_empty_parts` failpoint simulates the
    lease going stale right after the first empty part of the batch was dropped: the loop must
    stop there and leave the remaining empty parts to the current leader.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_clear_empty_parts"
    table = "test_clear_empty_mid_loop"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_CLEAR_EMPTY_MID_LOOP}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, old_parts_lifetime = 0,
                     merge_tree_clear_old_parts_interval_seconds = 60,
                     cleanup_delay_period = 60, cleanup_delay_period_random_add = 0
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1)")
        node1.query(f"INSERT INTO {table} VALUES (2)")

        # One covering empty part is committed per active part (the leader probe above may have
        # added parts of its own, so count them instead of hardcoding).
        parts_before = int(
            node1.query(
                f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                f" AND table = '{table}' AND active"
            ).strip()
        )
        assert parts_before >= 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # The DDL succeeds — the synchronous cleanup after it is best-effort — but its
            # `clearEmptyParts` pass must stop after the first drop.
            node1.query(f"TRUNCATE TABLE {table}")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

            assert node1.contains_in_log(
                f"Stopping the removal of empty parts after 1 of {parts_before}"
            ), "The per-part freshness re-check never fired inside the empty-parts loop"

            # Exactly one empty part was dropped; the rest stay active for the current leader.
            active_empty = int(
                node1.query(
                    f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                    f" AND table = '{table}' AND active AND rows = 0"
                ).strip()
            )
            assert active_empty == parts_before - 1, (
                "The empty-parts loop kept dropping parts after the lease went stale"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The table stays truncated after the lease is fresh again.
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_CLEAR_MUTATIONS_MID_LOOP = "12345678-abcd-abcd-abcd-12345678ab71"


def test_clear_old_mutations_stops_when_lease_goes_stale_mid_loop(started_cluster):
    """
    Regression for the freshness re-check inside `clearOldMutations`: the lease used to be
    checked only before entering the helper, so a stale leader could remove mutation files on the
    shared storage by name after the next leader had already reused the name for its own mutation.

    The `merge_tree_leader_election_stale_lease_mid_clear_old_mutations` failpoint simulates the
    lease going stale right after the first mutation file was removed: the loop must stop there.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_mid_clear_old_mutations"
    table = "test_clear_mutations_mid_loop"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_CLEAR_MUTATIONS_MID_LOOP}' (x UInt64, y UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, finished_mutations_to_keep = 100,
                     merge_tree_clear_old_parts_interval_seconds = 60,
                     cleanup_delay_period = 60, cleanup_delay_period_random_add = 0
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1, 0)")
        for value in (10, 20):
            node1.query(
                f"ALTER TABLE {table} UPDATE y = {value} WHERE 1 SETTINGS mutations_sync = 1"
            )

        mutations_before = int(
            node1.query(
                f"SELECT count() FROM system.mutations WHERE database = currentDatabase()"
                f" AND table = '{table}' AND is_done"
            ).strip()
        )
        assert mutations_before >= 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # `TRUNCATE` removes all finished mutations in its synchronous cleanup.
            node1.query(f"TRUNCATE TABLE {table}")
            assert node1.contains_in_log(
                f"Stopping the removal of mutations after 1 of {mutations_before}"
            ), "The freshness re-check never fired inside the mutation cleanup loop"
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table}").strip()) == 0
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_MERGE_TMP_COLLISION = "12345678-abcd-abcd-abcd-12345678ab27"


def test_merge_after_failover_does_not_collide_with_stale_tmp_dir(started_cluster):
    """
    Regression for the per-node scoping of the background-merge temporary directory names: the
    merged part name is deterministic, so `tmp_merge_<part>` used to be the same path on every
    node sharing the data path. A leader that died (or lost its lease) mid-merge left that
    directory on shared storage, and the new leader, selecting the same merge, collided with it
    (`DIRECTORY_ALREADY_EXISTS`) instead of making progress.

    The merge temp directory is now scoped with the same per-node token as the insert / partition
    DDL temp names (`tmp_merge_<token>_<part>`), so the new leader's merge must succeed. The
    `merge_task_pause_after_temporary_directory_created` failpoint holds the leader's merge at
    the point where its temporary directory exists on shared storage, and a hard kill leaves the
    directory behind.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    failpoint = "merge_task_pause_after_temporary_directory_created"
    table = "test_merge_tmp_collision"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_MERGE_TMP_COLLISION}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        attach_table_on_second_node(node2, table_name=table, uuid=SHARED_UUID_MERGE_TMP_COLLISION)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1)")
        leader.query(f"INSERT INTO {table} VALUES (2)")

        # Hold the merge on the leader right after its temporary directory was created on the
        # shared storage, then kill the node so the directory is left behind (a graceful failure
        # would remove it: temporary parts are deleted on destruction).
        leader.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        optimize_error = []

        def run_optimize():
            try:
                leader.query(f"OPTIMIZE TABLE {table} FINAL")
            except Exception as e:
                optimize_error.append(e)

        optimize_thread = threading.Thread(target=run_optimize)
        optimize_thread.start()
        try:
            leader.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
            # The failpoint is global on this node, so a system-table merge could have been the
            # first to pause. Make sure OUR merge is the one holding a temporary directory (its
            # pause point is reached within moments of the merge registering).
            deadline = time.monotonic() + 60
            while (
                leader.query(
                    f"SELECT count() FROM system.merges WHERE table = '{table}'"
                ).strip()
                == "0"
            ):
                assert time.monotonic() < deadline, "The merge never started on the leader"
                time.sleep(0.5)
            time.sleep(2)
        finally:
            leader.stop_clickhouse(kill=True)
            optimize_thread.join()

        # The follower must take over (session_timeout = 5s) and be able to run the SAME merge —
        # its temporary directory name is scoped by its own node token, so the dead leader's
        # leftover directory does not collide with it.
        deadline = time.monotonic() + 60
        while True:
            try:
                follower.query(f"OPTIMIZE TABLE {table} FINAL", timeout=60)
                break
            except Exception as e:
                if "TABLE_IS_READ_ONLY" in str(e) and time.monotonic() < deadline:
                    time.sleep(1)
                    continue
                raise

        assert follower.query(
            f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
        ).split() == ["1", "2"]
        assert int(
            follower.query(
                f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                f" AND table = '{table}' AND active"
            ).strip()
        ) == 1, "OPTIMIZE FINAL on the new leader did not produce a single merged part"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_DEDUP_FENCE = "12345678-abcd-abcd-abcd-12345678ab28"


def test_insert_dedup_no_stale_block_ids_when_lease_goes_stale_before_commit(
    started_cluster,
):
    """
    Regression for the shared deduplication log vs. the commit-time publish fence: the insert
    path used to persist the `ADD` records (`MergeTreeDeduplicationLog::addPart`) BEFORE the
    fenced `transaction.commit`, so an `INSERT` rejected by the fence left durable block ids on
    shared storage while its part was renamed back to a temporary directory. The next leader
    would load those block ids and silently deduplicate — i.e. drop — the client's retry of the
    failed `INSERT`. Now the insert path only checks for duplicates before publishing and writes
    the `ADD` records after the fenced commit succeeded, so a rejected publish leaves no block
    ids behind.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_before_commit"
    table = "test_dedup_commit_fence"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_FENCE}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        # Sanity check that deduplication is active: the identical retry is dropped.
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="between the publishing renames and the commit"):
                node1.query(f"INSERT INTO {table} VALUES (10)")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        # The decisive check: reload the dedup log and the part set from shared storage, as the
        # next leader would after a failover. The retry of the rejected INSERT must be accepted;
        # with the old order the block id of the failed INSERT was already durable and the retry
        # was silently dropped.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (10)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
            "The retry of the fence-rejected INSERT was silently deduplicated: "
            "the failed INSERT left durable block ids in the shared deduplication log"
        )

        # And the successful insert's own ADD records must be durable: after another reload the
        # identical statement is deduplicated, not inserted twice.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (10)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
            "The ADD records of the successful INSERT were not durable on shared storage"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DEDUP_DROP = "12345678-abcd-abcd-abcd-12345678ab29"


def test_dedup_log_reconciled_when_lease_goes_stale_during_drop_records(started_cluster):
    """
    Regression for the shared deduplication log lagging behind a committed partition retirement:
    `TRUNCATE` (and `DROP`/`DETACH`/`REPLACE PARTITION`) retires partitions by committing
    covering empty parts and only then appends the matching `DROP` records to the deduplication
    log. `MergeTreeDeduplicationLog::dropPart` now re-checks the lease immediately before
    writing (a stale leader finalizing/rotating shared log files would clobber the next
    leader's log), so a lease that goes stale in that window leaves durable block ids for data
    that is already dropped — and an `INSERT` retrying that data would be silently deduplicated.
    The takeover reload now reconciles the loaded log against the part set: block ids covered by
    an active empty (covering) part belong to dropped data and are dropped from the log under
    the fresh lease.

    The `merge_tree_leader_election_stale_lease_dedup_log_write` failpoint deterministically
    fails the lease re-check inside the deduplication-log write, exactly the AI-review scenario
    of a heartbeat stalling between the caller's entry-point lease check and the log mutation.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_dedup_log_write"
    table = "test_dedup_drop_reconcile"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_DROP}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        # The retirement itself (covering empty parts) commits, then the deduplication-log
        # update fails closed on the simulated stale lease: the client gets an error while the
        # data is dropped and the block ids survive in the shared log.
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Refusing to write the deduplication log"):
                node1.query(f"TRUNCATE TABLE {table}")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
            "TRUNCATE did not retire the partition"
        )

        # Reload from shared storage, as the next leader would after a failover. The takeover
        # reconciliation must drop the block ids covered by the active empty covering parts, so
        # re-inserting the truncated data is accepted instead of being silently deduplicated.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3, (
            "Re-inserting truncated data was silently deduplicated: the shared deduplication "
            "log still held block ids of dropped data after the takeover reload"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DEDUP_LOAD_ERROR = "12345678-abcd-abcd-abcd-12345678ab64"


def test_takeover_refused_when_dedup_log_cannot_be_read(started_cluster):
    """
    A takeover must not enable writes with a partial deduplication history.
    `MergeTreeDeduplicationLog::load` used to log and skip a log it could not read, so a
    transient read error made the new leader forget the block ids of that log, and a retried
    `INSERT` was inserted twice (a missing `ADD` record) or silently dropped (a missing `DROP`
    record). Under `leader_election` the error now aborts the takeover, which is retried on the
    next heartbeat with the complete history.

    The `merge_tree_deduplication_log_throw_on_load` failpoint (`ONCE`) fails one log read
    during the takeover reload.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_deduplication_log_throw_on_load"
    table = "test_dedup_load_error"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_LOAD_ERROR}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        node1.query(f"DETACH TABLE {table}")
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)

        assert node1.contains_in_log(
            "Failed to reload mutations or the deduplication log on leadership acquisition"
        ), "The takeover did not fail on the injected read error of the deduplication log"

        # The takeover that enabled writes loaded the complete history: the retry is deduplicated.
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3, (
            "The retried INSERT was not deduplicated: the takeover enabled writes "
            "with a partial deduplication history"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_CLEAR_EMPTY_COVERED = "12345678-abcd-abcd-abcd-12345678ab30"


def test_clear_empty_parts_keeps_tombstones_while_covered_parts_remain(started_cluster):
    """
    Regression for the covered-outdated re-check inside `clearEmptyParts`: an active empty
    covering part is the only durable tombstone for the outdated parts it covers, so it must
    not be retired while any covered part is still present (a part still held by a long-running
    reader, or a delete that rolled back after an I/O failure). `clearEmptyParts` used to
    snapshot all active empty parts and drop them unconditionally; after a restart or failover
    the surviving old parts would be loaded again, undoing the `TRUNCATE` that produced the
    empty parts.

    The `merge_tree_grab_old_parts_skip` failpoint simulates the cleanup round that cannot
    remove any covered outdated part yet (`TRUNCATE` marks them for immediate removal, so
    without the failpoint the synchronous post-DDL cleanup deletes them before
    `clearEmptyParts` runs and the covering parts legitimately stop covering).
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_grab_old_parts_skip"
    table = "test_clear_empty_covered"
    try:
        # Long background-cleanup intervals: only the synchronous post-DDL cleanup runs
        # while the failpoint is enabled, so the state checked below is deterministic.
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_CLEAR_EMPTY_COVERED}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS},
                     merge_tree_clear_old_parts_interval_seconds = 60,
                     cleanup_delay_period = 60, cleanup_delay_period_random_add = 0
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1)")
        node1.query(f"INSERT INTO {table} VALUES (2)")

        # A background merge of the empty covering parts would change the active-part count
        # this test asserts on; the tombstone invariant itself does not depend on merges.
        node1.query(f"SYSTEM STOP MERGES {table}")

        # One covering empty part is committed per active part (the leader probe above may
        # have added parts of its own, so count them instead of hardcoding).
        parts_before = int(
            node1.query(
                f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                f" AND table = '{table}' AND active"
            ).strip()
        )
        assert parts_before >= 2

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        node1.query(f"TRUNCATE TABLE {table}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0

        # Every empty covering part must survive the synchronous post-DDL `clearEmptyParts`:
        # the covered outdated parts are still on disk, so retiring the tombstones now would
        # let the covered parts resurrect on the next reload.
        active_empty = int(
            node1.query(
                f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                f" AND table = '{table}' AND active AND rows = 0"
            ).strip()
        )
        assert active_empty == parts_before, (
            "clearEmptyParts retired an empty covering part while its covered outdated "
            "parts were still present"
        )
        assert node1.contains_in_log(
            "Not dropping empty part"
        ), "The covered-outdated re-check never fired inside clearEmptyParts"

        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The tombstones are intact, so a full reload must still see the table truncated
        # (with the bug, the covered parts of a retired tombstone would be loaded again).
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
            "TRUNCATE was undone after a reload: covered outdated parts were resurrected"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_NO_KEEPER = "12345678-abcd-abcd-abcd-12345678ab31"


def test_leader_election_without_keeper(started_cluster):
    """
    The headline contract is active/standby failover WITHOUT ClickHouse Keeper: coordination
    happens through conditional writes on the S3 lease file only. Every other multi-node test
    in this suite runs on nodes that also have Keeper configured, so a hidden dependency on a
    Keeper-backed startup or cleanup path would go unnoticed there. This scenario runs the
    happy path and a failover on two nodes with no Keeper configured at all.
    """
    ensure_node_up(node4_no_keeper)
    ensure_node_up(node5_no_keeper)
    table = "test_no_keeper"
    try:
        create_table_on_first_node(node4_no_keeper, table, SHARED_UUID_NO_KEEPER)
        attach_table_on_second_node(node5_no_keeper, table, SHARED_UUID_NO_KEEPER)

        leader, followers = wait_for_leader(
            [node4_no_keeper, node5_no_keeper], table_name=table
        )
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        # The follower refreshes the parts list from shared storage (no Keeper involved).
        deadline = time.monotonic() + 60
        rows = ""
        while time.monotonic() < deadline:
            rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            if rows == "1\n2\n3":
                break
            time.sleep(1)
        assert rows == "1\n2\n3", (
            f"Follower without Keeper did not observe the leader's writes, got: {rows!r}"
        )

        # Failover: stop the leader, the follower must take over on its own.
        leader.stop_clickhouse()
        deadline = time.monotonic() + 60
        took_over = False
        while time.monotonic() < deadline:
            try:
                follower.query(f"INSERT INTO {table} VALUES (10)")
                took_over = True
                break
            except Exception as e:
                if "TABLE_IS_READ_ONLY" in str(e):
                    time.sleep(2)
                    continue
                raise
        assert took_over, "Follower without Keeper did not take over leadership"

        rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
        assert rows == "1\n2\n3\n10", (
            f"New leader without Keeper lost rows across the failover, got: {rows!r}"
        )

        leader.start_clickhouse()

        # The restarted original leader must rejoin as a follower. Retry until its
        # table is loaded, but reject a single successful write because the new
        # leader still owns the lease.
        deadline = time.monotonic() + 60
        old_leader_is_readonly = False
        while time.monotonic() < deadline:
            try:
                leader.query(f"INSERT INTO {table} VALUES (999)")
            except Exception as e:
                if "TABLE_IS_READ_ONLY" in str(e):
                    old_leader_is_readonly = True
                    break
                time.sleep(1)
                continue
            raise AssertionError(
                "Restarted old leader without Keeper accepted a write while the "
                "new leader holds the lease"
            )

        assert old_leader_is_readonly, (
            "Restarted old leader without Keeper did not become read-only"
        )

        # Rejoining as a follower must also refresh the row written after
        # failover, without relying on ClickHouse Keeper.
        expected = "1\n2\n3\n10"
        deadline = time.monotonic() + 60
        rows = ""
        while time.monotonic() < deadline:
            rows = leader.query(
                f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
            ).strip()
            if rows == expected:
                break
            time.sleep(1)
        assert rows == expected, (
            "Restarted old leader without Keeper did not refresh the full "
            f"post-failover row set, got: {rows!r}"
        )
    finally:
        ensure_node_up(node4_no_keeper)
        for node in (node4_no_keeper, node5_no_keeper):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_FOLLOWER_DROP = "12345678-abcd-abcd-abcd-12345678ab32"


def test_follower_drop_table_keeps_shared_data(started_cluster):
    """
    The documented contract is that `DROP TABLE` on a follower is a local-metadata-only
    operation: it must never touch the shared object-storage prefix, because the follower
    cannot prove the data is not owned by a live leader. This exercises the destructive
    path directly: the follower drops the table, then the leader must still be able to read
    and write the data, the part objects must still be present in S3, and a re-attached
    follower must see the same rows.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_follower_drop"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_FOLLOWER_DROP)
        attach_table_on_second_node(node2, table, SHARED_UUID_FOLLOWER_DROP)

        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        # Pick a real committed part and locate its S3 prefix so the check below is
        # anchored to the shared data, not only to query results served from caches.
        part_name = leader.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND rows > 1 LIMIT 1"
        ).strip()
        assert part_name
        part_prefix = find_part_object_key_prefix(SHARED_UUID_FOLLOWER_DROP, part_name)
        assert part_prefix, "Could not locate the part's S3 prefix before the drop"

        follower.query(f"DROP TABLE {table} SYNC")

        # The shared part objects must still be in the bucket after the follower's drop.
        objects_after_drop = list(
            cluster.minio_client.list_objects(
                cluster.minio_bucket, part_prefix, recursive=True
            )
        )
        assert objects_after_drop, (
            "DROP TABLE on the follower removed shared S3 data owned by the leader"
        )

        # The leader is untouched: it still reads the data and accepts writes.
        rows = leader.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
        assert rows == "1\n2\n3", (
            f"Leader lost data after a follower-side DROP TABLE, got: {rows!r}"
        )
        leader.query(f"INSERT INTO {table} VALUES (10)")

        # A re-attached follower sees the same (and the new) rows.
        attach_table_on_second_node(follower, table, SHARED_UUID_FOLLOWER_DROP)
        expected = "1\n2\n3\n10"
        deadline = time.monotonic() + 60
        rows = ""
        while time.monotonic() < deadline:
            rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            if rows == expected:
                break
            time.sleep(1)
        assert rows == expected, (
            f"Re-attached follower does not see the shared data, got: {rows!r}"
        )
    finally:
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_LAZY_FOLLOWER_DROP = "12345678-abcd-abcd-abcd-12345678ab49"


def attach_lazy_database_with_table(node, database, table, uuid):
    """Attach `table` in a fresh `lazy_load_tables = 1` database and leave it unloaded.

    Returns with the table present in the catalog as an unloaded `StorageTableProxy`:
    the database is detached and re-attached after the `ATTACH TABLE`, so the table is
    only known from its metadata file and its real `StorageMergeTree` has never been
    constructed. That is the shape in which `DROP TABLE` reaches
    `StorageTableProxy::drop` rather than `StorageMergeTree::drop`.
    """
    node.query(f"DROP DATABASE IF EXISTS {database} SYNC")
    node.query(f"CREATE DATABASE {database} ENGINE = Atomic SETTINGS lazy_load_tables = 1")
    node.query(
        f"""
        ATTACH TABLE {database}.{table} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {TABLE_SETTINGS}
        """
    )
    node.query(f"DETACH DATABASE {database}")
    node.query(f"ATTACH DATABASE {database}")
    engine = node.query(
        f"SELECT engine FROM system.tables WHERE database = '{database}' AND name = '{table}'"
    ).strip()
    assert engine == "TableProxy", (
        f"The table is not an unloaded lazy proxy (engine = {engine!r}), "
        "so the scenario under test was not reached"
    )


def test_follower_lazy_drop_table_keeps_shared_data(started_cluster):
    """
    The lazy sibling of `test_follower_drop_table_keeps_shared_data`. That test drops an
    already-loaded table, which goes through `StorageMergeTree::drop` and asks the
    `StorageMergeTree` itself whether the per-disk cleanup must be skipped. A table in a
    `lazy_load_tables = 1` database that has never been accessed is a `StorageTableProxy`
    instead, and the drop goes through `StorageTableProxy::drop`: it must materialize the
    nested storage, delegate the drop to it, and — crucially — keep the materialized
    storage around, because `DatabaseCatalog::dropTableFinally` queries
    `dropSkipsDataDirectoryCleanup` right after `drop()` returns. A proxy that dropped its
    reference (or never took one) falls back to the unsafe default of `false`, and the
    catalog then runs `removeRecursive` over `store/<uuid>` on the shared `plain_rewritable`
    disk — destroying the data of a live leader from a follower's local drop.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_lazy_follower_drop"
    database = "lazy_follower_drop_db"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_LAZY_FOLLOWER_DROP)
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        part_name = node1.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND rows > 1 LIMIT 1"
        ).strip()
        assert part_name
        part_prefix = find_part_object_key_prefix(SHARED_UUID_LAZY_FOLLOWER_DROP, part_name)
        assert part_prefix, "Could not locate the part's S3 prefix before the drop"

        # The second node attaches the same table into a lazy database and never touches it,
        # so it stays an unloaded proxy. It is a follower by construction: node1 holds the
        # lease and the proxy has not even constructed a `MergeTree` to contend for it.
        attach_lazy_database_with_table(
            node2, database, table, SHARED_UUID_LAZY_FOLLOWER_DROP
        )
        node2.query(f"DROP TABLE {database}.{table} SYNC")

        # The proxy must have answered `dropSkipsDataDirectoryCleanup` on behalf of the
        # nested `MergeTree`. The check is anchored to this table's UUID so an earlier
        # (eagerly loaded) drop in the same session cannot satisfy it.
        skip_lines = node2.grep_in_log("Skipping per-disk data cleanup of dropped table")
        assert SHARED_UUID_LAZY_FOLLOWER_DROP in skip_lines, (
            "The catalog did not skip the per-disk cleanup for the dropped lazy proxy, "
            f"so the shared data was only saved by chance. Matching log lines: {skip_lines!r}"
        )

        objects_after_drop = list(
            cluster.minio_client.list_objects(
                cluster.minio_bucket, part_prefix, recursive=True
            )
        )
        assert objects_after_drop, (
            "DROP TABLE of an unloaded lazy proxy on the follower removed shared S3 data "
            "owned by the leader"
        )

        # The leader is untouched: it still reads the data and accepts writes.
        rows = node1.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
        assert rows == "1\n2\n3", (
            f"Leader lost data after a follower-side lazy DROP TABLE, got: {rows!r}"
        )
        node1.query(f"INSERT INTO {table} VALUES (10)")

        # And a freshly attached follower still sees all of it.
        attach_table_on_second_node(node2, table, SHARED_UUID_LAZY_FOLLOWER_DROP)
        expected = "1\n2\n3\n10"
        deadline = time.monotonic() + 60
        rows = ""
        while time.monotonic() < deadline:
            rows = node2.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            if rows == expected:
                break
            time.sleep(1)
        assert rows == expected, (
            f"Re-attached follower does not see the shared data, got: {rows!r}"
        )
    finally:
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass
        try:
            node2.query(f"DROP DATABASE IF EXISTS {database} SYNC")
        except Exception:
            pass


SHARED_UUID_LEADER_DROP = "12345678-abcd-abcd-abcd-12345678ab33"


def test_leader_drop_table_keeps_shared_data(started_cluster):
    """
    Mirror of `test_follower_drop_table_keeps_shared_data` for the leader side: the documented
    contract is that `DROP TABLE` is a local-metadata-only operation on the leader too — the
    shared prefix may still be attached on other nodes, and there is no shared refcount to
    prove otherwise. This PR rewires both `DatabaseOnDisk::dropTable` and
    `DatabaseCatalog::dropTableFinally` for that behavior, so a leader-side cleanup regression
    must not merge green: the elected leader drops the table, the shared `S3` prefix must
    survive, the surviving follower must take over leadership and read/write the data, and a
    freshly re-attached peer must see the original rows.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_leader_drop"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_LEADER_DROP)
        attach_table_on_second_node(node2, table, SHARED_UUID_LEADER_DROP)

        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        # Pick a real committed part and locate its S3 prefix so the check below is
        # anchored to the shared data, not only to query results served from caches.
        part_name = leader.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND rows > 1 LIMIT 1"
        ).strip()
        assert part_name
        part_prefix = find_part_object_key_prefix(SHARED_UUID_LEADER_DROP, part_name)
        assert part_prefix, "Could not locate the part's S3 prefix before the drop"

        leader.query(f"DROP TABLE {table} SYNC")

        # The shared part objects must still be in the bucket after the leader's drop.
        objects_after_drop = list(
            cluster.minio_client.list_objects(
                cluster.minio_bucket, part_prefix, recursive=True
            )
        )
        assert objects_after_drop, (
            "DROP TABLE on the leader removed shared S3 data still attached on a follower"
        )

        # The follower takes over leadership once the dropped leader's lease expires,
        # then it must read the shared data and accept writes.
        new_leader, _ = wait_for_leader([follower], table_name=table)
        rows = new_leader.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
        assert rows == "1\n2\n3", (
            f"Follower lost data after a leader-side DROP TABLE, got: {rows!r}"
        )
        new_leader.query(f"INSERT INTO {table} VALUES (10)")

        # A freshly attached peer (the former leader) sees the same (and the new) rows.
        attach_table_on_second_node(leader, table, SHARED_UUID_LEADER_DROP)
        expected = "1\n2\n3\n10"
        deadline = time.monotonic() + 60
        rows = ""
        while time.monotonic() < deadline:
            rows = leader.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
            if rows == expected:
                break
            time.sleep(1)
        assert rows == expected, (
            f"Re-attached peer does not see the shared data after a leader-side drop, got: {rows!r}"
        )
    finally:
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_DEDUP_MID_BATCH = "12345678-abcd-abcd-abcd-12345678ab34"


def test_dedup_log_write_fenced_per_record_mid_batch(started_cluster):
    """
    Regression for the per-record lease fence in `MergeTreeDeduplicationLog::dropPart`: the
    lease used to be checked only once per call, but on the `S3` path (no append support)
    `rotateAndDropIfNeeded` finalizes/rotates a whole log file after every record, so dropping
    a covering part with many covered block ids can run past `leader_election_session_timeout`
    and keep rewriting the shared log after another node has taken over.

    The `merge_tree_leader_election_stale_lease_dedup_log_mid_batch` failpoint fails the lease
    re-check only once at least one record of the batch has been written: with the old
    once-per-call fence the `TRUNCATE` below would succeed, with the per-record fence it must
    stop mid-batch. The takeover reload then reconciles the partially written log against the
    part set, so re-inserting the truncated data is accepted.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_dedup_log_mid_batch"
    table = "test_dedup_mid_batch"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_MID_BATCH}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        # Three separate inserts produce three distinct block ids in the deduplication log
        # (plus the leader probe's block); merging them into one covering part makes the
        # later `dropPart` call write several records in a single batch.
        node1.query(f"INSERT INTO {table} VALUES (1)")
        node1.query(f"INSERT INTO {table} VALUES (2)")
        node1.query(f"INSERT INTO {table} VALUES (3)")
        node1.query(f"OPTIMIZE TABLE {table} FINAL")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3

        # The retirement itself (covering empty parts) commits, then the deduplication-log
        # batch stops on the simulated mid-batch stale lease: the client gets an error while
        # the data is dropped and some block ids survive in the shared log.
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Refusing to write the deduplication log"):
                node1.query(f"TRUNCATE TABLE {table}")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
            "TRUNCATE did not retire the partition"
        )

        # Reload from shared storage, as the next leader would after a failover. The takeover
        # reconciliation must drop the block ids of the partially processed batch, so
        # re-inserting the truncated data is accepted instead of being silently deduplicated.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 3, (
            "Re-inserting truncated data was silently deduplicated: the shared deduplication "
            "log still held block ids of dropped data after the mid-batch fence stop"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DEDUP_BEFORE_ROTATE = "12345678-abcd-abcd-abcd-12345678ab35"


def test_dedup_log_rotation_fenced_after_record(started_cluster):
    """
    Regression for the lease fence in front of the per-record rotation in
    `MergeTreeDeduplicationLog::dropPart`. Writing the `DROP` record and rotating the log are two
    separate mutations of the shared state: on the `S3` path (no append support)
    `rotateAndDropIfNeeded` finalizes the current numbered log file and opens the next one with
    `WriteMode::Rewrite`, so a lease that expires in the gap between the two used to leave a stale
    leader finalizing and creating log files of a sequence the next leader already owns.

    The `merge_tree_leader_election_stale_lease_dedup_log_before_rotate` failpoint fails the lease
    re-check only in that gap — after a record of the batch has been written and before the
    rotation that follows it. Without the fence in front of the rotation the `TRUNCATE` below
    succeeds (the failpoint is never consulted); with it the command must be rejected. The
    takeover reload then reconciles the partially written log against the part set, so
    re-inserting the truncated data is accepted instead of being silently deduplicated.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_dedup_log_before_rotate"
    table = "test_dedup_before_rotate"
    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_BEFORE_ROTATE}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 1

        # The retirement itself (covering empty parts) commits, then the deduplication-log batch
        # stops on the simulated stale lease in the record-to-rotation gap: the client gets an
        # error while the data is dropped and the block id survives in the shared log.
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Refusing to write the deduplication log"):
                node1.query(f"TRUNCATE TABLE {table}")
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 0, (
            "TRUNCATE did not retire the partition"
        )

        # Reload from shared storage, as the next leader would after a failover. The takeover
        # reconciliation must drop the surviving block id, so re-inserting the truncated data is
        # accepted.
        node1.query(f"DETACH TABLE {table}")
        node1.query(f"ATTACH TABLE {table}")
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 1, (
            "Re-inserting truncated data was silently deduplicated: the shared deduplication log "
            "still held the block id of dropped data after the pre-rotation fence stop"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DETACH_CLONE_ROLLBACK = "12345678-abcd-abcd-abcd-12345678ab36"


def test_detach_clone_removed_when_covering_part_creation_fails(started_cluster):
    """
    Regression for a `DETACH PART` / `DETACH PARTITION` that fails while the covering empty
    parts are being built: nothing of it may reach the shared storage, because a durable,
    attachable `detached/<part>` copy of a `DETACH` that never committed means that once the live
    part is retired for real, a normal `ATTACH PARTITION` re-imports its rows.

    The `merge_tree_create_empty_part_inject_failure` failpoint fails exactly that window: the
    empty parts are under construction and none of them is published yet. Asserted for both
    entrypoints, and then at the behavior level — the partition is dropped for real and attached
    back, which is where a leftover copy would resurrect the rows.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_create_empty_part_inject_failure"
    table = "test_detach_clone_rollback"

    def detached_count():
        return int(
            node1.query(
                f"SELECT count() FROM system.detached_parts"
                f" WHERE database = currentDatabase() AND table = '{table}'"
            ).strip()
        )

    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DETACH_CLONE_ROLLBACK}' (x UInt64)
            ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
            SETTINGS {TABLE_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {table} VALUES (1), (2), (3), (4)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4

        part_name = node1.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND partition = '1' AND rows > 0 LIMIT 1"
        ).strip()
        assert part_name

        # `DETACH PART`: the clone is durable when the injected failure fires, so the rollback
        # must remove it and the part must stay active.
        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="Injected failure into MergeTreeData::createEmptyPart"):
                node1.query(f"ALTER TABLE {table} DETACH PART '{part_name}'")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "DETACH PART failed before its commit but the part was still hidden"
            )
            assert detached_count() == 0, (
                "A DETACH PART rejected after writing its clone left the attachable copy behind"
            )

            # `DETACH PARTITION`: same fail-open window in the other entrypoint.
            with pytest.raises(Exception, match="Injected failure into MergeTreeData::createEmptyPart"):
                node1.query(f"ALTER TABLE {table} DETACH PARTITION 1")
            assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 4, (
                "DETACH PARTITION failed before its commit but the parts were still hidden"
            )
            assert detached_count() == 0, (
                "A DETACH PARTITION rejected after writing its clones left attachable copies behind"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive behavior-level check: retire the partition for real, then ATTACH it.
        # Nothing may come back — with the fail-open window, the stale clones of the rejected
        # DETACHes above would resurrect the dropped rows here.
        node1.query(f"ALTER TABLE {table} DROP PARTITION 1")
        assert node1.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip() == "2\n4"
        node1.query(f"ALTER TABLE {table} ATTACH PARTITION 1")
        rows = node1.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip()
        assert rows == "2\n4", (
            f"ATTACH PARTITION resurrected data from a DETACH that never committed, got: {rows!r}"
        )
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_DEDUP_EPOCH_WRITER = "12345678-abcd-abcd-abcd-12345678ab37"


def test_stale_dedup_writer_discarded_on_leadership_loss(started_cluster):
    """
    Regression for the shared deduplication-log writer surviving a leadership epoch change. On
    the supported `S3`/`plain_rewritable` path every rotation leaves the log's `current_writer`
    pointing at the NEXT numbered `deduplication_log_N.txt` in `WriteMode::Rewrite` (append is
    unsupported). If the node then loses leadership while alive, that writer used to be carried
    along and finalized later — by `shutdown` (e.g. `DETACH TABLE`), the destructor, or the log
    reload on a future reacquisition — overwriting file `N` with its (empty or stale) buffer,
    even though the intervening leader had already written its own records into file `N`. That
    silently erased dedup history, so a retried `INSERT` could be applied twice.

    Now the leadership-loss callback discards (cancels) the writer, and `shutdown` fails closed
    by cancelling instead of finalizing when the lease is no longer fresh.

    The live demotion is real, not simulated: node1 is suspended (`SIGSTOP`/freezer) past
    `leader_election_session_timeout`, node2 claims the lease and writes a dedup record — into
    exactly the file number node1's stale writer still points at — and after resuming, node1
    observes the lost lease and transitions to follower.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_dedup_writer_epoch"

    def lost_leadership_count(node):
        return int(
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    "grep -c 'Lost leadership, stopping background write operations'"
                    " /var/log/clickhouse-server/clickhouse-server.log || true",
                ]
            ).strip()
        )

    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_DEDUP_EPOCH_WRITER}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )
        wait_for_leader([node1], table_name=table)

        # Leaves node1's dedup-log writer open on the next numbered log file (every record
        # rotates on object storage without append support).
        node1.query(f"INSERT INTO {table} VALUES (1)")
        assert int(node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip()) == 1

        # The attach must carry the deduplication window too: the helper's definition would
        # leave node2 with `non_replicated_deduplication_window = 0`, i.e. no deduplication at
        # all after its takeover, and the final assertion would fail for an unrelated reason.
        node2.query(
            f"""
            ATTACH TABLE {table} UUID '{SHARED_UUID_DEDUP_EPOCH_WRITER}' (x UInt64)
            ENGINE = MergeTree ORDER BY x
            SETTINGS {TABLE_SETTINGS}, non_replicated_deduplication_window = 100
            """
        )

        baseline_losses = lost_leadership_count(node1)

        # Freeze node1 past the session timeout: the lease expires while the process — and its
        # open dedup-log writer — stays alive. node2 claims leadership and writes a dedup
        # record into the file number node1's stale writer still points at.
        with cluster.pause_container("node1"):
            wait_for_leader([node2], table_name=table)
            node2.query(f"INSERT INTO {table} VALUES (2)")

        # node1 resumes, observes node2's lease and demotes itself; wait until the
        # leadership-loss callback (which discards the stale writer) has actually run.
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if lost_leadership_count(node1) > baseline_losses:
                break
            time.sleep(1)
        assert lost_leadership_count(node1) > baseline_losses, (
            "node1 did not demote itself after its lease expired"
        )

        # Sanity: node2's deduplication is active — the retry is suppressed by its in-memory
        # state even before any reload.
        node2.query(f"INSERT INTO {table} VALUES (2)")
        assert int(node2.query(f"SELECT count() FROM {table} WHERE x = 2").strip()) == 1, (
            "Deduplication is not active on node2 after its takeover"
        )

        # The trigger of the old clobber: shutting the table down on the demoted node used to
        # finalize the stale writer, overwriting the log file that now holds node2's record.
        node1.query(f"DETACH TABLE {table}")

        # The decisive check: node2 reloads the dedup log from shared storage (as any leader
        # does on takeover) and the retried INSERT must still be deduplicated. With the stale
        # writer finalized, the record of `(2)` was erased and the retry inserted a duplicate.
        node2.query(f"DETACH TABLE {table}")
        node2.query(f"ATTACH TABLE {table}")
        wait_for_leader([node2], table_name=table)

        node2.query(f"INSERT INTO {table} VALUES (2)")
        assert int(node2.query(f"SELECT count() FROM {table} WHERE x = 2").strip()) == 1, (
            "The stale leader's dedup-log writer clobbered the new leader's log file: "
            "the retried INSERT was applied twice after the reload"
        )
        # And the table still has exactly the two real rows.
        assert node2.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").strip() == "1\n2"
    finally:
        try:
            node1.query(f"ATTACH TABLE {table}")
        except Exception:
            pass
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_MOVE_COMMIT_SRC = "12345678-abcd-abcd-abcd-12345678ab38"
SHARED_UUID_MOVE_COMMIT_DEST = "12345678-abcd-abcd-abcd-12345678ab39"


def test_move_partition_not_split_when_source_commit_fails(started_cluster):
    """
    Regression for the two-commit window of `MOVE PARTITION TO TABLE`: the command publishes and
    commits through TWO transactions (destination first, then source). `Transaction::commit`
    enforces the leadership fence itself and undoes only its OWN published renames, so a source
    side rejected AFTER the destination had already committed used to leave the moved partition
    visible in the destination while it was still present in the source — data duplicated by a
    command that returned an exception.

    The leadership fence is not the only way a commit can fail: once it passes, `commit` still
    calls `IDataPartStorage::commitTransaction`, `getActivePartsToReplace`,
    `addNewPartAndRemoveCovered` and `NonTransactionalRemovalLocks::store`, any of which can
    throw. So every throw-capable step of both commits now runs first (`prepareCommit`), and the
    two `commit` calls that follow cannot fail at all.

    The `merge_tree_leader_election_stale_lease_between_move_commits` failpoint fires after BOTH
    commit preconditions have passed and after the destination side has completed every step of
    its commit that can throw — its parts are durable under their persistent names and their
    removal locks are stored. That is the last point at which the command can still abort, and it
    stands in for a throw from the source's own post-validation commit work. The whole command
    must be undone — neither table may show the partition twice, including after both part sets
    are reloaded from shared storage.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_lease_between_move_commits"
    src = "test_move_commit_src"
    dest = "test_move_commit_dest"
    try:
        for table, uuid in (
            (src, SHARED_UUID_MOVE_COMMIT_SRC),
            (dest, SHARED_UUID_MOVE_COMMIT_DEST),
        ):
            node1.query(
                f"""
                CREATE TABLE {table} UUID '{uuid}' (x UInt64)
                ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
                SETTINGS {TABLE_SETTINGS}
                """
            )
            wait_for_leader([node1], table_name=table)

        node1.query(f"INSERT INTO {src} VALUES (11)")
        node1.query(f"INSERT INTO {src} VALUES (13)")

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            with pytest.raises(Exception, match="between the two commits"):
                node1.query(f"ALTER TABLE {src} MOVE PARTITION 1 TO TABLE {dest}")

            # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
            assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 2, (
                "MOVE PARTITION was rejected but the source lost rows"
            )
            assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 0, (
                "MOVE PARTITION was rejected after the destination commit: the partition is "
                "visible in both tables"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload both part sets from shared storage, as the next leader
        # would after a failover. A destination part committed by the aborted command would be
        # picked up here even if the in-memory view looked clean.
        for table in (src, dest):
            node1.query(f"DETACH TABLE {table}")
            node1.query(f"ATTACH TABLE {table}")
            wait_for_leader([node1], table_name=table)
        assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 2, (
            "The aborted MOVE PARTITION corrupted the source on shared storage"
        )
        assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 0, (
            "A committed destination part of the aborted MOVE PARTITION was left on shared storage"
        )

        # With the failpoint cleared the same command succeeds and moves the rows exactly once.
        node1.query(f"ALTER TABLE {src} MOVE PARTITION 1 TO TABLE {dest}")
        assert int(node1.query(f"SELECT count() FROM {src} WHERE x > 0").strip()) == 0
        assert int(node1.query(f"SELECT count() FROM {dest} WHERE x > 0").strip()) == 2
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        for table in (src, dest):
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_RESTORE_SRC = "12345678-abcd-abcd-abcd-12345678ab40"
SHARED_UUID_RESTORE_DST = "12345678-abcd-abcd-abcd-12345678ab41"


def test_restore_fenced_to_admission_epoch(started_cluster):
    """
    Regression for the `RESTORE` admission-epoch fence: the restore tasks copy every file of
    every part into `tmp_restore_*` directories under the table's shared prefix long after the
    command was admitted, and the final `attachRestoredParts` publishes them. All of those
    stages are fenced to the leadership epoch sampled at admission (carried through
    `RestoredPartsHolder`), so a lease lost during the restore — even if reacquired, i.e. under
    a NEW epoch — must abort the copy loop and must not publish anything.

    The `merge_tree_leader_election_stale_epoch_before_commit` failpoint fires inside
    `assertWritableLeaderAtEpoch`, deterministically simulating exactly that lose-and-reacquire
    epoch change between the restore's admission and its per-part fence.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
    src = "test_restore_src"
    dst = "test_restore_dst"
    backup_destination = (
        "S3('http://minio1:9001/root/backups/test_restore_fenced', "
        "'minio', 'ClickHouse_Minio_P@ssw0rd')"
    )
    # The destination is pre-created (and its leadership awaited) so that the restore's
    # admission check passes deterministically and the failpoint provably rejects at the
    # epoch fence, not at admission. The probe rows of `wait_for_leader` make the table
    # non-empty, hence `allow_non_empty_tables`; the pre-created definition has a different
    # UUID than the backed-up one, hence `allow_different_table_def`.
    restore_settings = "SETTINGS allow_non_empty_tables = true, allow_different_table_def = true"
    try:
        create_table_on_first_node(node1, src, SHARED_UUID_RESTORE_SRC)
        create_table_on_first_node(node1, dst, SHARED_UUID_RESTORE_DST)
        wait_for_leader([node1], table_name=src)
        wait_for_leader([node1], table_name=dst)

        node1.query(f"INSERT INTO {src} VALUES (1), (2), (3)")
        node1.query(f"BACKUP TABLE {src} TO {backup_destination}")

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            rejected = False
            try:
                node1.query(
                    f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}"
                )
            except Exception as e:
                msg = str(e)
                assert "Leadership epoch" in msg or "stale lease" in msg, (
                    f"RESTORE was rejected, but not by the leadership-epoch fence: {msg}"
                )
                rejected = True
            assert rejected, "RESTORE under a stale leadership epoch should have been rejected"

            # The rejection must leave nothing published in the destination.
            assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 0, (
                "The rejected RESTORE published parts into the destination"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        # The decisive check: reload the destination's part set from shared storage, as the
        # next leader would after a failover. A part streamed or published by the aborted
        # restore would be picked up here even if the in-memory view looked clean.
        node1.query(f"DETACH TABLE {dst}")
        node1.query(f"ATTACH TABLE {dst}")
        wait_for_leader([node1], table_name=dst)
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 0, (
            "The aborted RESTORE left parts on the destination's shared storage"
        )

        # With the failpoint cleared the same RESTORE succeeds and the rows become visible.
        node1.query(f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}")
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 3
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        for table in (src, dst):
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_VANISHED_PARTS = "12345678-abcd-abcd-abcd-12345678ab43"


def test_vanished_parts_retired_on_takeover(started_cluster):
    """
    Regression for the additive-only refresh path (`loadNewlyAppearedParts`): a replica used to
    learn about a retirement only through the covering empty part ("tombstone") the leader
    publishes for `TRUNCATE` / `DROP PARTITION` / `REPLACE PARTITION` / `MOVE PARTITION`. That
    tombstone is itself removed by `clearEmptyParts` once the parts it covers are gone from the
    shared storage, so a replica that did not refresh in that window missed the retirement
    entirely — it kept serving the dropped partition, and kept those parts active when it later
    took over as the leader.

    The refresh now also diffs the active set against the storage listing and retires the parts
    that vanished (`retirePartsVanishedFromStorage`), which is what makes the retirement converge
    without the tombstone. The same function serves the periodic follower refresh and the
    takeover scan; the takeover is exercised here because it is both the dangerous case (the
    stale replica becomes the writer) and the deterministic one (the scan is forced by the
    leadership change).

    The follower's periodic refresh is frozen with the `merge_tree_refresh_parts_skip` failpoint
    once it has loaded the parts, so that it provably keeps the pre-`DROP PARTITION` view while
    the leader publishes and then cleans up the tombstone. The takeover scan calls
    `loadNewlyAppearedParts` directly and is not affected by that failpoint.

    The leader removes a part only after every other node has refreshed its parts past the
    retirement, unless the reader file of that node has expired. So the follower is stalled as a
    whole while the leader cleans up: its heartbeat is paused too, and it stops rewriting its
    reader file. The heartbeat is resumed before the takeover, with the refresh still frozen.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    failpoint = "merge_tree_refresh_parts_skip"
    pause_heartbeat = "merge_tree_leader_election_pause_heartbeat"
    table = "test_vanished_parts"
    columns = "(x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"

    def parts_of_dropped_partition(node):
        return int(
            node.query(
                f"SELECT count() FROM system.parts WHERE database = currentDatabase()"
                f" AND table = '{table}' AND active AND partition = '1'"
            ).strip()
        )

    try:
        # Aggressive cleanup on the leader: the tombstone must actually be removed from the
        # shared storage during the test, which is the situation the fix is about. The dropped
        # parts are no longer removed by `DROP PARTITION` itself (the reader file of the follower
        # is still fresh then), but by the cleanup thread, whose iteration that removes nothing
        # is followed by a sleep of `max_cleanup_delay_period`.
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_VANISHED_PARTS}' {columns}
            SETTINGS {TABLE_SETTINGS},
                     old_parts_lifetime = 0,
                     merge_tree_clear_old_parts_interval_seconds = 1,
                     cleanup_delay_period = 1, max_cleanup_delay_period = 1,
                     cleanup_delay_period_random_add = 0
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")
        node1.query(f"INSERT INTO {table} VALUES (2), (4)")

        node2.query(
            f"""
            ATTACH TABLE {table} UUID '{SHARED_UUID_VANISHED_PARTS}' {columns}
            SETTINGS {TABLE_SETTINGS}
            """
        )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1, "node1 must stay the leader for this scenario"
        follower = followers[0]

        # The follower needs one periodic refresh to pick up the parts (its snapshot of the
        # `plain_rewritable` path map predates the table), and is frozen right afterwards.
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if follower.query(
                f"SELECT x FROM {table} WHERE x > 0 ORDER BY x"
            ).split() == ["1", "2", "3", "4"]:
                break
            time.sleep(1)
        assert follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3", "4",
        ], "The follower did not load the parts written by the leader"

        follower.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        follower.query(f"SYSTEM ENABLE FAILPOINT {pause_heartbeat}")

        node1.query(f"ALTER TABLE {table} DROP PARTITION 1")
        assert node1.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == ["2", "4"]

        # Wait until nothing of the dropped partition is left on the leader: neither the dropped
        # parts nor the covering empty part that retired them. From this moment on, the shared
        # storage holds no record of the retirement at all. The leader starts once the reader file
        # of the stalled follower has expired.
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if parts_of_dropped_partition(node1) == 0:
                break
            time.sleep(1)
        assert parts_of_dropped_partition(node1) == 0, (
            "The covering empty part of DROP PARTITION was not cleaned up on the leader, "
            "so the scenario under test was not reached"
        )

        # Precondition: the dropped partition is still active in the follower's frozen view.
        # (Its data is gone from the shared storage, so the rows themselves are not readable
        # there any more — the point is that the follower still considers the part part of the
        # table, and would keep it after becoming the leader.)
        assert parts_of_dropped_partition(follower) == 1, (
            "The follower refreshed although its periodic refresh is disabled"
        )

        # The follower takes over with that stale view. The takeover scan must retire the parts
        # that are no longer on the shared storage; before the fix the new leader resurrected the
        # dropped partition and served it as the authoritative data.
        follower.query(f"SYSTEM DISABLE FAILPOINT {pause_heartbeat}")
        node1.stop_clickhouse(kill=True)
        wait_for_leader([follower], table_name=table)
        follower.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
        assert rows == ["2", "4"], (
            f"The new leader resurrected the partition dropped by the previous leader, got: {rows}"
        )
        assert follower.contains_in_log("no longer exists on the shared storage"), (
            "The vanished-parts retirement never ran during the takeover scan"
        )

        # Retiring a vanished part must also subtract its contribution from the table's size
        # counters: `loadDataPart` adds it when it loads a part into the `Active` state, and
        # `retirePartsVanishedFromStorage` forgets an `Active` part. A retirement that only
        # flipped the state bit left `total_rows` / `total_bytes` (and with them everything
        # built on `getTotalActiveSizeInBytes` — the `RESTORE` non-empty-table check, the
        # drop-size check, the insert part-limit throttling) counting the dropped partition
        # forever. The counters and the active parts are read in one query, and the mismatch
        # they detect is permanent, so a bounded wait cannot hide it — it only tolerates the
        # brief window in which a background cleanup retires a part between the two reads.
        deadline = time.monotonic() + 30
        counters = None
        while time.monotonic() < deadline:
            counters = follower.query(
                f"""
                SELECT
                    (SELECT total_rows FROM system.tables
                     WHERE database = currentDatabase() AND name = '{table}') AS counter_rows,
                    (SELECT sum(rows) FROM system.parts
                     WHERE database = currentDatabase() AND table = '{table}' AND active) AS active_rows,
                    (SELECT total_bytes FROM system.tables
                     WHERE database = currentDatabase() AND name = '{table}') AS counter_bytes,
                    (SELECT sum(bytes_on_disk) FROM system.parts
                     WHERE database = currentDatabase() AND table = '{table}' AND active) AS active_bytes
                """
            ).split()
            if counters[0] == counters[1] and counters[2] == counters[3]:
                break
            time.sleep(1)
        assert counters[0] == counters[1] and counters[2] == counters[3], (
            "The size counters still include the retired parts "
            f"(total_rows = {counters[0]} vs {counters[1]} rows in active parts, "
            f"total_bytes = {counters[2]} vs {counters[3]} bytes in active parts)"
        )

        # And the resurrection must not come back through a reload of the shared storage either.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        wait_for_leader([follower], table_name=table)
        assert follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "2", "4",
        ], "The dropped partition came back after reloading from the shared storage"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for name in (failpoint, pause_heartbeat):
                try:
                    node.query(f"SYSTEM DISABLE FAILPOINT {name}")
                except Exception:
                    pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_MOVED_PARTS_REFRESH = "12345678-abcd-abcd-abcd-12345678ab51"
SHARED_UUID_MOVED_PARTS_TAKEOVER = "12345678-abcd-abcd-abcd-12345678ab52"

MOVED_PARTS_COLUMNS = "(x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"

# The leader must really delete the source copy during the test — that is the situation both
# tests below are about — so it cleans up outdated parts as soon as they appear.
MOVED_PARTS_SETTINGS = (
    f"{TABLE_SETTINGS},"
    " old_parts_lifetime = 0,"
    " merge_tree_clear_old_parts_interval_seconds = 1,"
    " cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
)


def _partition_disks(node, table, partition):
    """The disks the node currently has parts of `partition` on, active and outdated alike."""
    return sorted(
        node.query(
            f"SELECT DISTINCT disk_name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND partition = '{partition}'"
        ).split()
    )


def _active_partition_disk(node, table, partition):
    """The disk the node believes the active part of `partition` is on, or '' if it has none."""
    return node.query(
        f"SELECT DISTINCT disk_name FROM system.parts WHERE database = currentDatabase()"
        f" AND table = '{table}' AND active AND partition = '{partition}'"
    ).strip()


def _wait_until(predicate, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(1)
    return False


def _move_partition_and_wait_for_cleanup(leader, table, partition, disk):
    """Move `partition` to `disk` on the leader and wait until the source copy is really gone."""
    leader.query(f"ALTER TABLE {table} MOVE PARTITION {partition} TO DISK '{disk}'")
    assert _active_partition_disk(leader, table, partition) == disk, (
        f"MOVE PARTITION did not put partition {partition} on disk {disk}"
    )
    assert _wait_until(
        lambda: _partition_disks(leader, table, partition) == [disk]
    ), (
        "The leader did not clean up the source copy of the moved partition, so the scenario "
        f"under test was not reached (partition {partition} is still on "
        f"{_partition_disks(leader, table, partition)})"
    )


def test_moved_parts_followed_by_follower_refresh(started_cluster):
    """
    Regression for the disk-blind refresh path. `MOVE PARTITION TO DISK` / `MOVE PARTITION TO
    VOLUME` and `TTL`-driven moves keep the part directory name and change only the disk the part
    lives on, and the refresh scan used to key its listing of the shared storage by the bare
    directory name. A moved part was therefore neither "vanished" (the directory name is still in
    the listing, on the other disk) nor "newly appeared" (`data_parts_by_info` already holds that
    part info), so a follower kept an active part pointing at the copy the leader had already
    deleted from the old disk: reads of that partition go to a path that no longer exists, and the
    dangling part is carried into this replica's own leadership after a failover.

    `leader_election` accepts multi-volume policies as long as every disk is a shared
    `plain_rewritable` S3 disk, which is exactly what this module's `s3` policy is (volume `main`
    is disk `s3`, volume `move` is disk `s3_move`), so this is a supported configuration rather
    than one the setting rejects.

    Here the move is observed through the follower's periodic refresh; the takeover scan is
    covered by `test_moved_parts_followed_on_takeover`.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_moved_parts_refresh"

    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_MOVED_PARTS_REFRESH}' {MOVED_PARTS_COLUMNS}
            SETTINGS {MOVED_PARTS_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")
        node1.query(f"INSERT INTO {table} VALUES (2), (4)")

        node2.query(
            f"""
            ATTACH TABLE {table} UUID '{SHARED_UUID_MOVED_PARTS_REFRESH}' {MOVED_PARTS_COLUMNS}
            SETTINGS {MOVED_PARTS_SETTINGS}
            """
        )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1, "node1 must stay the leader for this scenario"
        follower = followers[0]

        # The follower needs one periodic refresh to pick up the parts: its snapshot of the
        # `plain_rewritable` path map predates the table.
        assert _wait_until(
            lambda: follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
            == ["1", "2", "3", "4"]
        ), "The follower did not load the parts written by the leader"
        assert _active_partition_disk(follower, table, "1") == "s3", (
            "Precondition: the follower must start out holding the partition on the source disk"
        )

        # The count of all the rows of the table, with the rows of the probes of `is_leader`
        # (`x = 0`): only a count without a filter is answered from the metadata of the parts,
        # so it is the one that does not read the files that are gone from `s3` after the move.
        # Nothing is inserted from here to the failover, and the follower has every part.
        rows_in_table = node1.query(f"SELECT count() FROM {table}")
        assert _wait_until(
            lambda: follower.query(f"SELECT count() FROM {table}") == rows_in_table
        ), "The follower did not load all the parts written by the leader"

        # The first refresh of the follower that replaces the part by its copy fails. The part
        # must stay in place then, and the next refresh replaces it.
        follower.query("SYSTEM ENABLE FAILPOINT merge_tree_refresh_parts_commit_throw_once")

        _move_partition_and_wait_for_cleanup(node1, table, "1", "s3_move")

        def follower_follows_the_move():
            # The rows of the moved part are in the table all the time, so the follower must
            # never answer without them: it keeps the part until the copy on the new disk is
            # loaded, and replaces the part by the copy at once.
            assert follower.query(f"SELECT count() FROM {table}") == rows_in_table, (
                "The follower answers without the rows of the part that the leader moved"
            )
            return _active_partition_disk(follower, table, "1") == "s3_move"

        # The whole point: the follower must follow the part to its new disk. Before the fix it
        # kept pointing at the deleted copy on `s3` indefinitely.
        assert _wait_until(follower_follows_the_move), (
            "The follower did not follow the moved partition to its new disk, it still reports "
            f"{_active_partition_disk(follower, table, '1')!r}"
        )
        assert follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3", "4",
        ], "The follower cannot read the partition the leader moved to another disk"
        # The follower refreshes its listings of the two disks separately. Whichever of them shows
        # the move first, the follower does not forget the part before its copy is loaded.

        # And the moved partition must survive the failover that the stale disk pointer used to
        # break: the new leader reads and serves it from the disk it is actually on.
        node1.stop_clickhouse(kill=True)
        wait_for_leader([follower], table_name=table)
        assert follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3", "4",
        ], "The new leader lost the partition the previous leader had moved"
        assert _active_partition_disk(follower, table, "1") == "s3_move"

        # A full reload from the shared storage must agree — in particular, nothing removed the
        # moved part from the storage while reconciling the two disks.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        wait_for_leader([follower], table_name=table)
        assert follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3", "4",
        ], "The moved partition is not on the shared storage any more"
        assert _active_partition_disk(follower, table, "1") == "s3_move"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            try:
                node.query("SYSTEM DISABLE FAILPOINT merge_tree_refresh_parts_commit_throw_once")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


def test_moved_parts_followed_on_takeover(started_cluster):
    """
    The same disk-blind refresh defect as `test_moved_parts_followed_by_follower_refresh`, but
    reconciled by the leadership takeover scan instead of the periodic follower refresh. This is
    both the dangerous case and the deterministic one: the replica with the stale disk pointer
    becomes the writer, and the scan is forced by the leadership change rather than by a timer.

    The takeover scan is also the path that must not "fix" the move by deleting data. It replays
    the cleanup the read-only follower loaders skip, and a copy whose part info is already in
    memory is reported as a duplicate — which the takeover scan removes from the shared storage.
    The scan does not take the moved copy for such a duplicate: the part in memory is not listed
    on its disk anymore, so the copy replaces it. The `DETACH` / `ATTACH` at the end (a full
    reload from the shared storage) is the assertion that the only remaining copy of the
    partition is still there.

    The follower's periodic refresh is frozen with `merge_tree_refresh_parts_skip` once it has
    loaded the parts, so it provably keeps its pre-move view while the leader performs the move.
    The takeover scan calls `loadNewlyAppearedParts` directly and is not affected by it.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    failpoint = "merge_tree_refresh_parts_skip"
    table = "test_moved_parts_takeover"

    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_MOVED_PARTS_TAKEOVER}' {MOVED_PARTS_COLUMNS}
            SETTINGS {MOVED_PARTS_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1), (3)")
        node1.query(f"INSERT INTO {table} VALUES (2), (4)")

        node2.query(
            f"""
            ATTACH TABLE {table} UUID '{SHARED_UUID_MOVED_PARTS_TAKEOVER}' {MOVED_PARTS_COLUMNS}
            SETTINGS {MOVED_PARTS_SETTINGS}
            """
        )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1, "node1 must stay the leader for this scenario"
        follower = followers[0]

        assert _wait_until(
            lambda: follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
            == ["1", "2", "3", "4"]
        ), "The follower did not load the parts written by the leader"

        follower.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        assert _active_partition_disk(follower, table, "1") == "s3"

        _move_partition_and_wait_for_cleanup(node1, table, "1", "s3_move")

        # Precondition: the move is invisible to the follower, whose refresh is frozen.
        assert _active_partition_disk(follower, table, "1") == "s3", (
            "The follower refreshed although its periodic refresh is disabled"
        )

        node1.stop_clickhouse(kill=True)
        wait_for_leader([follower], table_name=table)
        follower.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        assert _active_partition_disk(follower, table, "1") == "s3_move", (
            "The takeover scan did not follow the moved partition to its new disk, the new leader "
            f"still reports {_active_partition_disk(follower, table, '1')!r}"
        )
        rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
        assert rows == ["1", "2", "3", "4"], (
            f"The new leader cannot read the partition the previous leader moved, got: {rows}"
        )

        # The takeover scan must not have removed the moved copy from the shared storage as a
        # duplicate of the stale part it was replacing: reload everything and look again.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        wait_for_leader([follower], table_name=table)
        rows = follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
        assert rows == ["1", "2", "3", "4"], (
            f"The takeover scan deleted the moved partition from the shared storage, got: {rows}"
        )
        assert _active_partition_disk(follower, table, "1") == "s3_move"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_VANISHED_PATCH_PARTS = "12345678-abcd-abcd-abcd-12345678ab54"

VANISHED_PATCH_COLUMNS = "(x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x"

# Lightweight updates require the two materialized helper columns. The leader must really delete
# the patch directory from the shared storage during the test - that is the situation under test -
# so it cleans outdated parts up as soon as they appear.
VANISHED_PATCH_SETTINGS = (
    f"{TABLE_SETTINGS},"
    " enable_block_number_column = 1,"
    " enable_block_offset_column = 1,"
    " old_parts_lifetime = 0,"
    " merge_tree_clear_old_parts_interval_seconds = 1,"
    # `max_cleanup_delay_period` is load-bearing, not a duplicate of `cleanup_delay_period`: the
    # cleanup thread is adaptive, and an iteration that cleans nothing sleeps for the *maximum*
    # delay (300s by default) whatever `cleanup_delay_period` says. The first iteration here runs
    # before the table has any data, so with the default the next one - the one that would drop
    # the unused patch part - lands long after the test has given up waiting.
    " cleanup_delay_period = 1, max_cleanup_delay_period = 1,"
    " cleanup_delay_period_random_add = 0"
)


def _active_patch_parts(node, table):
    """The patch parts the node currently holds active, by name."""
    return sorted(
        node.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND startsWith(partition_id, 'patch-')"
        ).split()
    )


def test_vanished_patch_parts_retired_on_refresh_and_takeover(started_cluster):
    """
    The refresh reconciliation used to look at `DataPartKind::Regular` parts only, so a patch part
    was reported as newly appeared but never as vanished. Patch parts are the one kind the leader
    removes from the shared storage entirely on its own schedule - `clearUnusedPatchParts` drops a
    patch once every active part of its partition has been raised past it, publishing no covering
    part - so the storage listing is the only record of that removal, and a follower kept the patch
    active in memory forever. That keeps `hasPatchParts`, `getPatchPartsVectorForInternalUsage` and
    `total_uncompressed_bytes_in_patches` non-empty after a failover: the projection, statistics and
    top-k fast paths stay disabled, and a later lightweight `UPDATE` can be rejected with
    `TOO_LARGE_LIGHTWEIGHT_UPDATES` on the strength of bytes that are no longer there.

    Both reconciliation paths are asserted in one scenario, because they must agree: the periodic
    follower refresh first, then the takeover scan, which is the dangerous one (the replica holding
    the stale patch becomes the writer). The closing `DETACH` / `ATTACH` - a full reload from the
    shared storage - is what shows the reconciliation converged to the storage rather than to a
    lucky in-memory state.

    Merges are stopped on the leader until the follower has provably loaded the patch: a background
    merge would materialize it, and the scenario needs the follower to hold a patch that the leader
    then deletes.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_vanished_patch_parts"

    try:
        node1.query(
            f"""
            CREATE TABLE {table} UUID '{SHARED_UUID_VANISHED_PATCH_PARTS}' {VANISHED_PATCH_COLUMNS}
            SETTINGS {VANISHED_PATCH_SETTINGS}
            """
        )
        wait_for_leader([node1], table_name=table)
        # Stopped before the first insert, so no background merge can materialize the patch early.
        node1.query(f"SYSTEM STOP MERGES {table}")
        # Two parts in partition 1, so that the `OPTIMIZE` below has a real merge to perform.
        node1.query(f"INSERT INTO {table} VALUES (1, 1)")
        node1.query(f"INSERT INTO {table} VALUES (3, 3)")
        node1.query(f"INSERT INTO {table} VALUES (2, 2), (4, 4)")

        node1.query(
            f"UPDATE {table} SET y = y + 100 WHERE x = 1",
            settings={"enable_lightweight_update": 1},
        )
        patch_parts = _active_patch_parts(node1, table)
        assert len(patch_parts) == 1, (
            f"Precondition: the lightweight update must leave exactly one patch part, got {patch_parts}"
        )

        node2.query(
            f"""
            ATTACH TABLE {table} UUID '{SHARED_UUID_VANISHED_PATCH_PARTS}' {VANISHED_PATCH_COLUMNS}
            SETTINGS {VANISHED_PATCH_SETTINGS}
            """
        )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1, "node1 must stay the leader for this scenario"
        follower = followers[0]

        # The follower needs one periodic refresh to pick up the parts: its snapshot of the
        # `plain_rewritable` path map predates the table.
        assert _wait_until(
            lambda: _active_patch_parts(follower, table) == patch_parts
        ), (
            "Precondition: the follower must load the patch part written by the leader, it has "
            f"{_active_patch_parts(follower, table)}"
        )
        assert follower.query(f"SELECT y FROM {table} WHERE x = 1").strip() == "101", (
            "The follower does not apply the patch part it loaded"
        )

        # The documented follower contract: a lightweight update is fenced with
        # `TABLE_IS_READ_ONLY` (it must not build a patch part), and `OPTIMIZE ... DRY RUN` is
        # rejected with `SUPPORT_IS_DISABLED` on every node, the follower included.
        error = follower.query_and_get_error(
            f"UPDATE {table} SET y = y + 1000 WHERE x = 2",
            settings={"enable_lightweight_update": 1},
        )
        assert "TABLE_IS_READ_ONLY" in error, (
            f"Follower lightweight UPDATE: expected TABLE_IS_READ_ONLY, got: {error}"
        )
        assert _active_patch_parts(follower, table) == patch_parts, (
            "The rejected follower lightweight update changed the set of patch parts: "
            f"{_active_patch_parts(follower, table)}"
        )
        follower_part = follower.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active AND partition_id = '1' LIMIT 1"
        ).strip()
        error = follower.query_and_get_error(
            f"OPTIMIZE TABLE {table} DRY RUN PARTS '{follower_part}'"
        )
        assert "SUPPORT_IS_DISABLED" in error, (
            f"Follower OPTIMIZE ... DRY RUN: expected SUPPORT_IS_DISABLED, got: {error}"
        )

        # Materialize the patch on the leader, which makes it unused, and let the leader clean it
        # up: dropped from the active set, then deleted from the shared storage.
        node1.query(f"SYSTEM START MERGES {table}")
        node1.query(f"OPTIMIZE TABLE {table} PARTITION 1 FINAL")
        assert _wait_until(lambda: _active_patch_parts(node1, table) == []), (
            "Precondition: the leader did not remove the now-unused patch part, so the scenario "
            f"under test was not reached (it still has {_active_patch_parts(node1, table)})"
        )

        # The whole point: the follower must forget the patch whose directory is gone. Before the
        # fix it kept it active indefinitely, with its bytes still counted.
        assert _wait_until(lambda: _active_patch_parts(follower, table) == []), (
            "The follower did not retire the patch part the leader deleted from the shared "
            f"storage, it still reports {_active_patch_parts(follower, table)}"
        )
        assert follower.query(f"SELECT y FROM {table} WHERE x = 1").strip() == "101", (
            "The follower lost the update after the patch part was retired"
        )

        # And the takeover scan must agree, on the replica that held the stale patch.
        node1.stop_clickhouse(kill=True)
        wait_for_leader([follower], table_name=table)
        assert _active_patch_parts(follower, table) == [], (
            "The takeover scan re-introduced the deleted patch part: "
            f"{_active_patch_parts(follower, table)}"
        )
        assert follower.query(f"SELECT y FROM {table} WHERE x = 1").strip() == "101", (
            "The new leader lost the update the previous leader had materialized"
        )

        # A full reload from the shared storage must agree with the reconciled in-memory state - in
        # particular, nothing deleted the merged part that carries the materialized update.
        # `WHERE x > 0` excludes the `x = 0` probe rows inserted by `wait_for_leader`.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        assert _active_patch_parts(follower, table) == []
        assert follower.query(f"SELECT y FROM {table} WHERE x > 0 ORDER BY x").split() == [
            "101", "2", "3", "4",
        ], "The reload from the shared storage disagrees with the reconciled state"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            try:
                node.query(f"SYSTEM START MERGES {table}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_BACKUP_ON_FOLLOWER = "12345678-abcd-abcd-abcd-12345678ab60"
SHARED_UUID_BACKUP_ON_FOLLOWER_RESTORED = "12345678-abcd-abcd-abcd-12345678ab61"


def test_backup_rejected_on_follower(started_cluster):
    """
    `BACKUP TABLE` must be taken on the writable leader. A follower sees the parts the leader
    commits only after its next periodic refresh, so a backup built from its in-memory part set
    used to succeed while silently missing data already committed to the shared storage. The
    leader does not know which parts a follower's backup references either, so it could delete
    them in the middle of the backup. The follower rejects the `BACKUP` instead; the leader's
    backup is the positive control and must hold every row.

    For the same reason a backup that the leader has admitted reads the files only in the
    leadership epoch of its admission: after a leadership change the parts may be removed, and
    their names may be given to other parts.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_backup_on_follower"
    restored = "test_backup_on_follower_restored"
    copy = "test_backup_on_follower_copy"
    backup_destination = (
        "S3('http://minio1:9001/root/backups/test_backup_rejected_on_follower', "
        "'minio', 'ClickHouse_Minio_P@ssw0rd')"
    )
    fenced_backup_destination = (
        "S3('http://minio1:9001/root/backups/test_backup_rejected_on_follower_fenced', "
        "'minio', 'ClickHouse_Minio_P@ssw0rd')"
    )

    try:
        create_table_on_first_node(node1, table, SHARED_UUID_BACKUP_ON_FOLLOWER)
        attach_table_on_second_node(node2, table, SHARED_UUID_BACKUP_ON_FOLLOWER)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1), (2), (3)")

        error = follower.query_and_get_error(f"BACKUP TABLE {table} TO {backup_destination}")
        assert "TABLE_IS_READ_ONLY" in error, (
            f"Expected the follower to reject BACKUP with TABLE_IS_READ_ONLY, got: {error}"
        )

        # `ATTACH` / `REPLACE PARTITION FROM` a `leader_election` source clones the parts that the server sees, so a
        # follower is refused for the same reason. The leader is the positive control.
        for node in (leader, follower):
            node.query(
                f"CREATE TABLE {copy} (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 's3'"
            )
        for query in (
            f"ALTER TABLE {copy} ATTACH PARTITION tuple() FROM {table}",
            f"ALTER TABLE {copy} REPLACE PARTITION tuple() FROM {table}",
        ):
            error = follower.query_and_get_error(query)
            assert "TABLE_IS_READ_ONLY" in error, (
                f"Expected the follower to reject `{query}` with TABLE_IS_READ_ONLY, got: {error}"
            )
        leader.query(f"ALTER TABLE {copy} REPLACE PARTITION tuple() FROM {table}")
        assert leader.query(f"SELECT x FROM {copy} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3",
        ], "REPLACE PARTITION FROM on the leader does not hold every committed row"

        # `FREEZE` / `UNFREEZE` are not supported on `plain_rewritable`, and on a follower they are
        # rejected with the same `SUPPORT_IS_DISABLED` as on the leader: the check of the disk in
        # `checkAlterPartitionIsPossible` runs before the leadership check, and nothing is written.
        for query in (
            f"ALTER TABLE {table} FREEZE WITH NAME 'test_backup_on_follower'",
            f"ALTER TABLE {table} UNFREEZE WITH NAME 'test_backup_on_follower'",
        ):
            error = follower.query_and_get_error(query)
            assert "SUPPORT_IS_DISABLED" in error and "is not supported for disk" in error, (
                f"Expected the follower to reject `{query}` with SUPPORT_IS_DISABLED, got: {error}"
            )

        # The failpoint presents another leadership epoch to every check after the admission (as in
        # `test_restore_fenced_to_admission_epoch`), so the backup is admitted and fails at a file.
        failpoint = "merge_tree_leader_election_stale_epoch_before_commit"
        leader.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            error = leader.query_and_get_error(f"BACKUP TABLE {table} TO {fenced_backup_destination}")
        finally:
            leader.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        assert "TABLE_IS_READ_ONLY" in error and "the leadership has changed since the backup was admitted" in error, (
            f"Expected the backup to fail at a file read in another leadership epoch, got: {error}"
        )

        leader.query(f"BACKUP TABLE {table} TO {backup_destination}")
        # Same pattern as `test_restore_fenced_to_admission_epoch`: the destination is pre-created and
        # its leadership awaited, so that the restore is admitted. It holds the probe rows of
        # `wait_for_leader` and has a different UUID, hence the two settings; `x > 0` excludes them.
        create_table_on_first_node(leader, restored, SHARED_UUID_BACKUP_ON_FOLLOWER_RESTORED)
        wait_for_leader([leader], table_name=restored)
        leader.query(
            f"RESTORE TABLE {table} AS {restored} FROM {backup_destination} "
            "SETTINGS allow_non_empty_tables = true, allow_different_table_def = true"
        )
        assert leader.query(f"SELECT x FROM {restored} WHERE x > 0 ORDER BY x").split() == [
            "1", "2", "3",
        ], "The leader's backup does not hold every committed row"
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for name in (table, restored, copy):
                try:
                    node.query(f"DROP TABLE IF EXISTS {name} SYNC")
                except Exception:
                    pass


SHARED_UUID_RESTORE_BROKEN_SRC = "12345678-abcd-abcd-abcd-12345678ab44"
SHARED_UUID_RESTORE_BROKEN_DST = "12345678-abcd-abcd-abcd-12345678ab45"


def test_restore_broken_part_as_detached_fenced_to_admission_epoch(started_cluster):
    """
    Regression for the `restore_broken_parts_as_detached = 1` branch of `RESTORE`.

    Every other stage of a restore is fenced to the leadership epoch that admitted the command,
    but the broken-part branch used to escape that fence: after the last per-file
    `assertWritableLeaderAtEpoch` of the copy loop, a non-retryable load failure went straight to
    `renameToDetached("broken-from-backup")`. That rename publishes the part under a persistent
    name in the SHARED `detached/` namespace and nothing ever removes it again — the part is never
    published, so the restore's final publish fence does not see it. A node that lost the lease
    after copying the part (even one that reacquired it under a NEW epoch) could therefore leave a
    `broken-from-backup_*` entry behind from a `RESTORE` that was rejected.

    The `merge_tree_restored_part_load_failure` failpoint drives the broken-part branch without a
    corrupted backup, and `merge_tree_leader_election_stale_lease_before_restore_detach_broken`
    makes exactly that one fence — and no earlier one — see a stale epoch, so the copy loop still
    runs to completion and the test provably exercises the new check.
    """
    ensure_node_up(node1)
    load_failure = "merge_tree_restored_part_load_failure"
    stale_epoch = "merge_tree_leader_election_stale_lease_before_restore_detach_broken"
    src = "test_restore_broken_src"
    dst = "test_restore_broken_dst"
    backup_destination = (
        "S3('http://minio1:9001/root/backups/test_restore_broken_fenced', "
        "'minio', 'ClickHouse_Minio_P@ssw0rd')"
    )
    # Same rationale as `test_restore_fenced_to_admission_epoch`: the destination is pre-created
    # (and its leadership awaited) so the restore is admitted and can only be rejected at the
    # fence. `wait_for_leader`'s probe rows make it non-empty, and its UUID differs from the
    # backed-up one.
    restore_settings = (
        "SETTINGS allow_non_empty_tables = true, allow_different_table_def = true, "
        "restore_broken_parts_as_detached = true"
    )

    def detached_broken_parts(table):
        return node1.query(
            f"SELECT name FROM system.detached_parts "
            f"WHERE table = '{table}' AND reason = 'broken-from-backup' ORDER BY name"
        ).split()

    try:
        create_table_on_first_node(node1, src, SHARED_UUID_RESTORE_BROKEN_SRC)
        create_table_on_first_node(node1, dst, SHARED_UUID_RESTORE_BROKEN_DST)
        # The backup holds every active part of the source: the probe-row part written by
        # `wait_for_leader` as well as the part of the INSERT below. Merges are stopped so that
        # set is exactly what `system.parts` reports right before the BACKUP.
        node1.query(f"SYSTEM STOP MERGES {src}")
        wait_for_leader([node1], table_name=src)
        wait_for_leader([node1], table_name=dst)

        node1.query(f"INSERT INTO {src} VALUES (1), (2), (3)")
        backed_up_parts = node1.query(
            f"SELECT name FROM system.parts WHERE table = '{src}' AND active ORDER BY name"
        ).split()
        assert len(backed_up_parts) >= 2, f"Unexpected part set in the source: {backed_up_parts}"
        node1.query(f"BACKUP TABLE {src} TO {backup_destination}")
        # The always-on (`REGULAR`) load-failure failpoint breaks every restored part, so a
        # RESTORE admitted under a fresh epoch detaches each of them.
        expected_broken_parts = sorted(f"broken-from-backup_{part}" for part in backed_up_parts)

        node1.query(f"SYSTEM ENABLE FAILPOINT {load_failure}")
        node1.query(f"SYSTEM ENABLE FAILPOINT {stale_epoch}")
        try:
            rejected = False
            try:
                node1.query(
                    f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}"
                )
            except Exception as e:
                msg = str(e)
                assert "Leadership epoch" in msg or "stale lease" in msg, (
                    f"RESTORE was rejected, but not by the leadership-epoch fence: {msg}"
                )
                rejected = True
            assert rejected, (
                "A RESTORE whose broken part is detached under a stale leadership epoch "
                "should have been rejected"
            )
            assert detached_broken_parts(dst) == [], (
                "The rejected RESTORE detached a broken part under a stale leadership epoch"
            )
        finally:
            node1.query(f"SYSTEM DISABLE FAILPOINT {stale_epoch}")

        # The decisive check: reload the destination's part set from shared storage, as the next
        # leader would after a failover. A `broken-from-backup_*` directory written by the aborted
        # restore is in the shared `detached/` prefix and would show up here.
        node1.query(f"DETACH TABLE {dst}")
        node1.query(f"ATTACH TABLE {dst}")
        wait_for_leader([node1], table_name=dst)
        assert detached_broken_parts(dst) == [], (
            "The aborted RESTORE left a broken-from-backup part on the shared storage"
        )
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 0, (
            "The aborted RESTORE published parts into the destination"
        )

        # Positive control: with only the load failure injected — i.e. a fresh epoch — the very
        # same RESTORE reaches `renameToDetached` and does leave the broken part detached. This
        # proves the failpoint really drives the `restore_broken_parts_as_detached` branch, so
        # the assertions above are not vacuous.
        node1.query(f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}")
        assert detached_broken_parts(dst) == expected_broken_parts, (
            "The broken parts were not detached by a RESTORE admitted under a fresh epoch"
        )
    finally:
        for failpoint in (load_failure, stale_epoch):
            try:
                node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            except Exception:
                pass
        for table in (src, dst):
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_RESTORE_ADMISSION_SRC = "12345678-abcd-abcd-abcd-12345678ab46"
SHARED_UUID_RESTORE_ADMISSION_DST = "12345678-abcd-abcd-abcd-12345678ab47"


def find_lease_object_key(uuid):
    """Locate the S3 key of a table's `leader_election` lease file.

    The lease is written through the disk's object storage with the table's relative data path
    as the key - it is not remapped like the `plain_rewritable` part directories - so it is
    identified by its `<uuid>/leader_election` suffix. It must stay inside the key prefix of the
    disk's endpoint (`data/`), like the data objects, so only that prefix is searched.
    """
    suffix = f"/{uuid}/leader_election"
    for obj in cluster.minio_client.list_objects(
        cluster.minio_bucket, "data/", recursive=True
    ):
        if obj.object_name.endswith(suffix):
            return obj.object_name
    return None


def profile_event(node, name):
    result = node.query(f"SELECT value FROM system.events WHERE event = '{name}'").strip()
    return int(result) if result else 0


def test_restore_epoch_captured_at_admission(started_cluster):
    """
    Regression for WHEN the `RESTORE` admission epoch is sampled. Every stage of a restore is
    fenced to the leadership epoch of its admission (carried in `RestoredPartsHolder`), but the
    epoch used to be sampled only in `restorePartsFromBackup`, i.e. after `backup->hasFiles(...)`
    and the non-empty-table check had already run. A lease lost and reacquired in that window
    handed the restore the NEW epoch: it then passed every fence and restored into a table an
    interim leader may have written to meanwhile - the exact race the fence exists to close. The
    epoch is now captured in `StorageMergeTree::restoreDataFromBackup`, together with the
    admission check, before any backup metadata is read.

    The `merge_tree_leader_election_pause_after_restore_admission` failpoint holds the restore
    exactly in that window. While it is paused, the lease file on the shared storage is
    overwritten with a fresh lease of a foreign leader, so the node observes a genuine leadership
    loss (`MergeTreeLeaderElectionLost`); once that foreign lease expires the node reclaims it as
    a NEW epoch (`MergeTreeLeaderElectionAcquired`) and becomes writable again. This is a real
    lose-and-reacquire, not a simulated stale epoch. The resumed restore was admitted under the
    old epoch and must be rejected by the fence, leaving nothing on the shared storage.
    """
    ensure_node_up(node1)
    failpoint = "merge_tree_leader_election_pause_after_restore_admission"
    src = "test_restore_admission_src"
    dst = "test_restore_admission_dst"
    backup_destination = (
        "S3('http://minio1:9001/root/backups/test_restore_admission_epoch', "
        "'minio', 'ClickHouse_Minio_P@ssw0rd')"
    )
    # Same rationale as `test_restore_fenced_to_admission_epoch`: the destination is pre-created
    # (and its leadership awaited) so the restore is admitted deterministically and can only be
    # rejected at a fence. The probe rows of `wait_for_leader` make it non-empty, and its UUID
    # differs from the backed-up one.
    restore_settings = "SETTINGS allow_non_empty_tables = true, allow_different_table_def = true"
    restore_thread = None
    try:
        create_table_on_first_node(node1, src, SHARED_UUID_RESTORE_ADMISSION_SRC)
        create_table_on_first_node(node1, dst, SHARED_UUID_RESTORE_ADMISSION_DST)
        wait_for_leader([node1], table_name=src)
        wait_for_leader([node1], table_name=dst)

        node1.query(f"INSERT INTO {src} VALUES (1), (2), (3)")
        node1.query(f"BACKUP TABLE {src} TO {backup_destination}")

        lease_key = find_lease_object_key(SHARED_UUID_RESTORE_ADMISSION_DST)
        assert lease_key is not None, "The lease file of the destination table was not found"

        lost_before = profile_event(node1, "MergeTreeLeaderElectionLost")
        acquired_before = profile_event(node1, "MergeTreeLeaderElectionAcquired")

        restore_error = []

        def run_restore():
            try:
                node1.query(
                    f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}"
                )
            except Exception as e:
                restore_error.append(e)

        node1.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        restore_thread = threading.Thread(target=run_restore)
        restore_thread.start()
        node1.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)

        # The restore is admitted and paused before its first backup metadata read. Make node1
        # lose the lease for real: the next heartbeat reads a fresh lease of another leader.
        fake_lease = (
            '{"version":1,"leader_id":"interim-leader-of-test_restore_epoch_captured_at_admission",'
            f'"timestamp":{int(time.time())}}}'
        ).encode()
        cluster.minio_client.put_object(
            cluster.minio_bucket, lease_key, io.BytesIO(fake_lease), len(fake_lease)
        )
        deadline = time.monotonic() + 30
        while profile_event(node1, "MergeTreeLeaderElectionLost") == lost_before:
            assert time.monotonic() < deadline, "node1 did not observe the loss of its lease"
            time.sleep(0.5)

        # The foreign lease expires after `leader_election_session_timeout` (5 s) and node1, the
        # only participant, reclaims it: a new leadership epoch, the takeover sync, writability.
        wait_for_leader([node1], table_name=dst)
        assert profile_event(node1, "MergeTreeLeaderElectionAcquired") > acquired_before, (
            "node1 became writable again without a new leadership acquisition"
        )

        # Resume the restore. It was admitted under the previous epoch, so it must be rejected.
        node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        restore_thread.join(timeout=120)
        assert not restore_thread.is_alive(), "RESTORE did not finish after the pause was released"
        restore_thread = None
        assert restore_error, (
            "A RESTORE admitted under a lease that was lost and reacquired before its first "
            "backup metadata read was not rejected"
        )
        msg = str(restore_error[0])
        assert "Leadership epoch" in msg or "stale lease" in msg, (
            f"RESTORE was rejected, but not by the leadership-epoch fence: {msg}"
        )
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 0, (
            "The rejected RESTORE published parts into the destination"
        )

        # The decisive check: reload the destination's part set from shared storage, as the next
        # leader would after a failover.
        node1.query(f"DETACH TABLE {dst}")
        node1.query(f"ATTACH TABLE {dst}")
        wait_for_leader([node1], table_name=dst)
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 0, (
            "The rejected RESTORE left parts on the destination's shared storage"
        )

        # Positive control: with no leadership change in between, the same RESTORE succeeds.
        node1.query(f"RESTORE TABLE {src} AS {dst} FROM {backup_destination} {restore_settings}")
        assert int(node1.query(f"SELECT count() FROM {dst} WHERE x > 0").strip()) == 3
    finally:
        try:
            node1.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        except Exception:
            pass
        if restore_thread is not None:
            restore_thread.join(timeout=120)
        for table in (src, dst):
            try:
                node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_STALLED_LEADER = "12345678-abcd-abcd-abcd-12345678ab48"


def read_lease(uuid):
    """Return the parsed JSON of a table's lease file on the shared storage."""
    key = find_lease_object_key(uuid)
    assert key is not None, "The lease file was not found"
    response = cluster.minio_client.get_object(cluster.minio_bucket, key)
    try:
        return json.loads(response.read().decode())
    finally:
        response.close()
        response.release_conn()


def test_stalled_leader_reclaims_lease_as_new_epoch(started_cluster):
    """
    Regression for a leader whose heartbeat stalls past `leader_election_session_timeout` while another
    node takes the lease over, writes, and drops the lease again. When the stalled heartbeat resumed it
    found an expired foreign lease and re-took it through the claim path, but it still considered itself
    the leader (`was_leader`), so neither the leadership epoch was bumped nor the takeover sync ran: the
    node went on serving with a part set, block-number counter and deduplication log that predated the
    other node's writes, and writes admitted under the old lease could still commit. A lease re-taken
    through the claim/create path while still serving as leader is now handled as a loss followed by a
    fresh acquisition.

    The `merge_tree_leader_election_pause_heartbeat` failpoint stalls the heartbeat of the leader;
    the follower takes over, inserts a row and detaches the table so its lease expires; only then is
    the heartbeat released.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    failpoint = "merge_tree_leader_election_pause_heartbeat"
    table = "test_stalled_leader"
    paused_node = None
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_STALLED_LEADER)
        attach_table_on_second_node(node2, table, SHARED_UUID_STALLED_LEADER)
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1), (2)")

        lost_before = profile_event(leader, "MergeTreeLeaderElectionLost")
        acquired_before = profile_event(leader, "MergeTreeLeaderElectionAcquired")

        # Stall the leader's heartbeat: its lease is no longer renewed and expires.
        leader.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        paused_node = leader

        # The follower takes the lease over and writes a row the stalled leader knows nothing about.
        new_leader, _ = wait_for_leader([follower], table_name=table)
        assert new_leader is follower
        follower.query(f"INSERT INTO {table} VALUES (100)")

        # Detaching the table on the follower stops its election; its lease is no longer renewed. Release
        # the stalled heartbeat only once the lease has aged past `leader_election_session_timeout` (5 s),
        # so that the resumed heartbeat finds a foreign lease nobody renews. It must give up leadership on
        # it and, once it has observed the lease unchanged for the session timeout, take it over as a new
        # leader.
        follower.query(f"DETACH TABLE {table}")
        lease = read_lease(SHARED_UUID_STALLED_LEADER)
        assert lease["leader_id"] != "", "The follower's lease was not found"
        deadline = time.monotonic() + 60
        while time.time() - lease["timestamp"] <= 7:
            assert time.monotonic() < deadline, "The follower's lease did not age out"
            time.sleep(0.5)
            lease = read_lease(SHARED_UUID_STALLED_LEADER)

        leader.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        paused_node = None

        # The resumed heartbeat re-takes the lease. It must go through a real loss and acquisition ...
        wait_for_leader([leader], table_name=table)
        assert profile_event(leader, "MergeTreeLeaderElectionLost") > lost_before, (
            "The stalled leader re-took the lease without recording the loss of its previous lease"
        )
        assert profile_event(leader, "MergeTreeLeaderElectionAcquired") > acquired_before, (
            "The stalled leader re-took the lease without a new leadership acquisition (epoch)"
        )
        # ... whose takeover sync makes the interim leader's row visible ...
        rows = leader.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
        assert rows == ["1", "2", "100"], (
            f"The re-elected leader does not see the interim leader's write, got: {rows}"
        )
        # ... and advances the block-number counter past the interim leader's part, so the new part
        # does not collide with it on the shared storage.
        leader.query(f"INSERT INTO {table} VALUES (300)")
        rows = leader.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()
        assert rows == ["1", "2", "100", "300"], f"Unexpected rows after the re-election: {rows}"

        # The follower rejoins and sees the same data after a takeover-free refresh.
        follower.query(f"ATTACH TABLE {table}")
        deadline = time.monotonic() + 60
        while follower.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split() != [
            "1", "2", "100", "300",
        ]:
            assert time.monotonic() < deadline, "The follower did not observe the re-elected leader's data"
            time.sleep(1)
    finally:
        if paused_node is not None:
            try:
                paused_node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            except Exception:
                pass
        for node in (node1, node2):
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


GLOBAL_LEADER_ELECTION_CONFIG_PATH = (
    "/etc/clickhouse-server/config.d/zz_global_leader_election_default.xml"
)
GLOBAL_LEADER_ELECTION_CONFIG = (
    "<clickhouse><merge_tree><leader_election>1</leader_election></merge_tree></clickhouse>"
)


def test_global_leader_election_default_does_not_load_lazy_replicated(started_cluster):
    """
    Regression for the lazy `RENAME DATABASE` fast path.

    `DatabaseAtomic::renameDatabase` asks every table it holds whether the rename is allowed, via
    `IStorage::checkTableCanBeRenamedByDatabaseRename`. For an unloaded table that question is
    answered by `StorageTableProxy` without materializing the storage, from the `CREATE` query and
    the server-wide `merge_tree` defaults. Deciding it from the effective value of `leader_election`
    alone is not enough: only `StorageMergeTree` overrides the hook, so for any other engine the
    value says nothing at all.

    A `ReplicatedMergeTree` cannot carry `leader_election` in its own `CREATE` query — that is
    rejected at create/attach — and under a server-wide `merge_tree.leader_election = 1` default
    its stored definition, which does not state the setting, cannot be loaded. Under such a default
    the effective-value-only predicate materialized a lazy `ReplicatedMergeTree` on
    `RENAME DATABASE`, and materializing it throws, so a metadata-only rename failed because of an
    unrelated dormant table. `04339_leader_election_rename_database.sh` and `05099`/`05100` cover
    the `MergeTree` directions of the same hook.
    """
    node = node6_global_leader_election_default
    ensure_node_up(node)
    database = "lazy_global_le_db"
    try:
        node.query(f"DROP DATABASE IF EXISTS {database} SYNC")
        node.query(f"DROP DATABASE IF EXISTS {database}_new SYNC")
        node.query(f"CREATE DATABASE {database} ENGINE = Atomic SETTINGS lazy_load_tables = 1")
        # Created while the server-wide default is still off - the only order in which this
        # scenario is reachable, since `StorageReplicatedMergeTree` rejects `leader_election`.
        node.query(
            f"CREATE TABLE {database}.rmt (x UInt64) "
            "ENGINE = ReplicatedMergeTree('/clickhouse/tables/lazy_global_le', 'r1') ORDER BY x"
        )
        node.query(f"INSERT INTO {database}.rmt VALUES (42)")
        # A second engine that cannot carry the guard either, and whose materialization would
        # succeed: it pins the "was not loaded at all" half of the contract, which the
        # `ReplicatedMergeTree` above can only show by failing the rename.
        node.query(f"CREATE TABLE {database}.lg (x UInt64) ENGINE = Log")
        node.query(f"INSERT INTO {database}.lg VALUES (42)")

        # Turn the default on. `Context::getMergeTreeSettings` reads the `merge_tree` config
        # section once per process, so this needs a restart, not `SYSTEM RELOAD CONFIG`.
        node.replace_config(GLOBAL_LEADER_ELECTION_CONFIG_PATH, GLOBAL_LEADER_ELECTION_CONFIG)
        node.restart_clickhouse()

        # Both tables come back unloaded: a lazy database attaches nothing by itself.
        engines = node.query(
            f"SELECT name, engine FROM system.tables WHERE database = '{database}' ORDER BY name"
        )
        assert engines == "lg\tTableProxy\nrmt\tTableProxy\n", (
            f"The tables were not lazy after the restart, got: {engines}"
        )

        # The rename must not depend on those dormant tables: answering the guard for an engine
        # that does not implement it needs no storage.
        node.query(f"RENAME DATABASE {database} TO {database}_new")

        engines = node.query(
            f"SELECT name, engine FROM system.tables WHERE database = '{database}_new' ORDER BY name"
        )
        assert engines == "lg\tTableProxy\nrmt\tTableProxy\n", (
            f"`RENAME DATABASE` materialized a lazy table that cannot carry the guard, got: {engines}"
        )

        # And materializing it really would have failed the rename: an existing table does not
        # take the setting from the server-wide default, and its definition does not state it.
        # That is the table's own problem, not the rename's.
        error = node.query_and_get_error(f"SELECT x FROM {database}_new.rmt")
        assert "leader_election" in error, (
            f"Expected the `leader_election` rejection on materialization, got: {error}"
        )
    finally:
        node.remove_file_from_container(GLOBAL_LEADER_ELECTION_CONFIG_PATH)
        try:
            node.restart_clickhouse()
        except Exception:
            ensure_node_up(node)
        for name in (database, f"{database}_new"):
            try:
                node.query(f"DROP DATABASE IF EXISTS {name} SYNC")
            except Exception:
                pass


SHARED_UUID_OVERSIZED_LEASE = "12345678-abcd-abcd-abcd-12345678ab50"


def test_oversized_lease_object_is_reclaimed(started_cluster):
    """
    Regression for a lease object larger than the maximum lease size, which used to wedge the
    table in read-only mode forever. Such an object is corrupt by definition - no version of the
    lease protocol writes one - but `readSmallObjectAndGetObjectMetadata` throws
    `CANNOT_READ_ALL_DATA` before the payload ever reaches `parseLeaseContent`, so the
    corrupt-lease self-healing path was never reached: the heartbeat only demoted the node and
    retried, and every following heartbeat read the same object again. Nothing but deleting the
    object by hand could bring the table back. The size is now checked against the object metadata
    the heartbeat has already fetched, and an oversized lease is claimed like any other corrupt one.
    """
    ensure_node_up(node1)
    table = "test_oversized_lease"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_OVERSIZED_LEASE)
        wait_for_leader([node1], table_name=table)

        lease_key = find_lease_object_key(SHARED_UUID_OVERSIZED_LEASE)
        assert lease_key is not None, "The lease file of the table was not found"

        lost_before = profile_event(node1, "MergeTreeLeaderElectionLost")
        acquired_before = profile_event(node1, "MergeTreeLeaderElectionAcquired")

        # 8 KiB, twice `MAX_LEASE_FILE_SIZE`: the payload cannot be read at all, let alone parsed.
        oversized_lease = b"x" * 8192
        cluster.minio_client.put_object(
            cluster.minio_bucket, lease_key, io.BytesIO(oversized_lease), len(oversized_lease)
        )

        # The next heartbeat sees a lease that is not ours to renew and gives up leadership ...
        deadline = time.monotonic() + 30
        while profile_event(node1, "MergeTreeLeaderElectionLost") == lost_before:
            assert time.monotonic() < deadline, "node1 kept serving as leader over a corrupt lease"
            time.sleep(0.5)

        # ... and, in the same heartbeat, overwrites the corrupt object with a lease of its own,
        # which is a new leadership epoch. Without the fix this never happens and the table stays
        # read-only until the object is removed by hand.
        wait_for_leader([node1], table_name=table)
        assert profile_event(node1, "MergeTreeLeaderElectionAcquired") > acquired_before, (
            "node1 became writable again without a new leadership acquisition"
        )

        # The regression is a table that stays read-only forever. With a 5-second session timeout
        # a slow build (MSan) can miss a renewal right after the reclaim and briefly demote the
        # node again, so a transient `TABLE_IS_READ_ONLY` is retried within a bounded deadline.
        deadline = time.monotonic() + 60
        while True:
            try:
                node1.query(f"INSERT INTO {table} VALUES (7)")
                break
            except Exception as e:
                if "TABLE_IS_READ_ONLY" not in str(e) or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        assert node1.query(f"SELECT count() FROM {table} WHERE x > 0").strip() == "1"

        # The corrupt object is gone: what is at the lease path is a lease again.
        assert read_lease(SHARED_UUID_OVERSIZED_LEASE)["version"] == 1
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


def test_global_leader_election_default_and_detached_tables_on_rename(started_cluster):
    """
    Regression for `RENAME DATABASE` with permanently detached tables, under a server-wide
    `merge_tree.leader_election = 1` default.

    `DETACH TABLE ... PERMANENTLY` moves a table out of the database's `tables` map into
    `snapshot_detached_tables` and keeps its metadata, which `RENAME DATABASE` renames along with
    the database. The guard that asks every attached storage saw nothing to reject, so
    `DETACH TABLE` -> `RENAME DATABASE` -> `ATTACH TABLE` brought the same shared-storage table back
    under a new database name while the peers kept tracking the old one. The detached tables are now
    answered for from their own metadata, by the same predicate the lazy-table proxy uses.

    That predicate must keep looking at the query shape, not only at the engine name: a view has no
    engine of its own (a materialized view names the engine of its inner table, which is a table of
    its own), and the storage of a view never implements the hook, so a detached view must not block
    the rename just because the server-wide default is on.
    `05136_leader_election_rename_database_detached.sh` covers the directions that do not need such
    a default.

    The same table shows what the server-wide default means for a table that already exists: the
    table does not take `leader_election` from it. A stored definition is not written again, so the
    inherited value would not be recorded, and the table would write to the shared data without the
    lease after the default is removed. Such a definition is refused while the default enables the
    setting, and the table is the same as before when the default is removed.
    """
    node = node6_global_leader_election_default
    ensure_node_up(node)
    table_db = "detached_table_le_db"
    view_db = "detached_view_le_db"
    databases = (table_db, f"{table_db}_new", view_db, f"{view_db}_new")
    default_is_on = False
    try:
        for name in databases:
            node.query(f"DROP DATABASE IF EXISTS {name} SYNC")
        # Created while the server-wide default is still off: a `MergeTree` table on a local disk
        # cannot be created (nor attached) once it is on, and the tables must survive the restart
        # below as metadata only, which is what `PERMANENTLY` gives.
        node.query(f"CREATE DATABASE {table_db} ENGINE = Atomic SETTINGS lazy_load_tables = 1")
        node.query(f"CREATE TABLE {table_db}.mt (x UInt64) ENGINE = MergeTree ORDER BY x")
        node.query(f"INSERT INTO {table_db}.mt VALUES (42)")
        node.query(f"DETACH TABLE {table_db}.mt PERMANENTLY")

        node.query(f"CREATE DATABASE {view_db} ENGINE = Atomic SETTINGS lazy_load_tables = 1")
        node.query(f"CREATE VIEW {view_db}.v AS SELECT 1 AS x")
        node.query(f"DETACH VIEW {view_db}.v PERMANENTLY")

        # Turn the default on. `Context::getMergeTreeSettings` reads the `merge_tree` config section
        # once per process, so this needs a restart, not `SYSTEM RELOAD CONFIG`.
        node.replace_config(GLOBAL_LEADER_ELECTION_CONFIG_PATH, GLOBAL_LEADER_ELECTION_CONFIG)
        default_is_on = True
        node.restart_clickhouse()

        # The definition of the detached `MergeTree` table does not state the setting, and the
        # default enables it: the table cannot be attached until its definition says whether it
        # uses `leader_election`, so it may carry the guard: reject.
        error = node.query_and_get_error(f"RENAME DATABASE {table_db} TO {table_db}_new")
        assert "SUPPORT_IS_DISABLED" in error and "mt" in error, (
            f"The rename was not rejected because of the detached `leader_election` table: {error}"
        )
        assert (
            node.query(f"SELECT count() FROM system.databases WHERE name = '{table_db}_new'").strip()
            == "0"
        ), "The database was renamed despite the rejection"

        # The detached view cannot carry the guard, whatever the default is: rename it.
        node.query(f"RENAME DATABASE {view_db} TO {view_db}_new")
        detached = node.query(
            f"SELECT table FROM system.detached_tables WHERE database = '{view_db}_new'"
        ).strip()
        assert detached == "v", (
            f"The renamed database did not keep its detached view, got: {detached}"
        )

        # The existing table does not take the setting from the default: its stored definition
        # is refused, and not because of its disk, which is what a table with the setting would
        # be refused for.
        error = node.query_and_get_error(f"ATTACH TABLE {table_db}.mt")
        assert "does not state the `leader_election` setting" in error, (
            f"The stored definition was not refused under the server-wide default: {error}"
        )

        # Without the default the table is what it was: it never used `leader_election`.
        node.remove_file_from_container(GLOBAL_LEADER_ELECTION_CONFIG_PATH)
        node.restart_clickhouse()
        default_is_on = False
        node.query(f"ATTACH TABLE {table_db}.mt")
        assert node.query(f"SELECT x FROM {table_db}.mt").strip() == "42"
        assert "leader_election" not in node.query(f"SHOW CREATE TABLE {table_db}.mt")
    finally:
        if default_is_on:
            node.remove_file_from_container(GLOBAL_LEADER_ELECTION_CONFIG_PATH)
            try:
                node.restart_clickhouse()
            except Exception:
                ensure_node_up(node)
        for name in databases:
            try:
                node.query(f"DROP DATABASE IF EXISTS {name} SYNC")
            except Exception:
                pass


SHARED_UUID_SKEWED_LEASE_TIMESTAMP = "12345678-abcd-abcd-abcd-12345678ab62"


def test_lease_expiry_ignores_writer_wall_clock(started_cluster):
    """
    Lease expiry must not compare the wall clock of the node that wrote the lease with the wall
    clock of the node reading it. It used to: a lease whose persisted `timestamp` was more than
    `leader_election_session_timeout` in the past (or in the future) was claimed at the next
    heartbeat, so a follower whose clock was ahead of the leader's could take over a lease that the
    leader still considered valid - by up to a full session timeout during the takeover sync. A
    follower now considers a lease expired only after it has observed the same version (ETag) of it
    for `leader_election_session_timeout` on its own monotonic clock.

    A foreign lease is written with a timestamp far in the past, then far in the future, as if by a
    node with a badly skewed clock. node1, the only participant, must respect each of them for a
    full session timeout (5 s) before reclaiming the lease.
    """
    ensure_node_up(node1)
    table = "test_lease_skewed_timestamp"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_SKEWED_LEASE_TIMESTAMP)
        wait_for_leader([node1], table_name=table)

        lease_key = find_lease_object_key(SHARED_UUID_SKEWED_LEASE_TIMESTAMP)
        assert lease_key is not None, "The lease file of the table was not found"

        for row, skewed_timestamp in enumerate((1, int(time.time()) + 86400), start=1):
            fake_leader_id = f"skewed-clock-leader-{skewed_timestamp}"
            fake_lease = (
                f'{{"version":1,"leader_id":"{fake_leader_id}","timestamp":{skewed_timestamp}}}'
            ).encode()
            put_time = time.monotonic()
            cluster.minio_client.put_object(
                cluster.minio_bucket, lease_key, io.BytesIO(fake_lease), len(fake_lease)
            )

            deadline = put_time + 60
            while read_lease(SHARED_UUID_SKEWED_LEASE_TIMESTAMP)["leader_id"] == fake_leader_id:
                assert time.monotonic() < deadline, "node1 never reclaimed the foreign lease"
                time.sleep(0.25)
            reclaim_delay = time.monotonic() - put_time

            # The first observation is after the put, so the claim cannot come earlier than the
            # session timeout after it; leave a second for scheduling and rounding.
            assert reclaim_delay >= 4, (
                f"node1 claimed a foreign lease with timestamp {skewed_timestamp} after "
                f"{reclaim_delay:.1f} s, before observing it for the session timeout"
            )

            wait_for_leader([node1], table_name=table)
            node1.query(f"INSERT INTO {table} VALUES ({row})")
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_WRITER_SESSION_TIMEOUT = "12345678-abcd-abcd-abcd-12345678ab63"


def test_lease_expiry_respects_writer_session_timeout(started_cluster):
    """
    Nodes may attach the same table with different `leader_election_session_timeout` values. A
    follower must not expire a lease sooner than its writer may keep serving as the leader, which is
    bounded by the writer's session timeout, not the follower's: otherwise a node with a short timeout
    could take over the lease of a healthy leader with a long one and both would accept writes. The
    lease records the writer's `session_timeout_ms`, and the reader waits for the longer of the two.

    A foreign lease is written as if by a node with a 15 s session timeout. node1 (5 s) must respect
    it for the full 15 s before reclaiming it.
    """
    ensure_node_up(node1)
    table = "test_lease_writer_session_timeout"
    try:
        create_table_on_first_node(node1, table, SHARED_UUID_WRITER_SESSION_TIMEOUT)
        wait_for_leader([node1], table_name=table)

        lease = read_lease(SHARED_UUID_WRITER_SESSION_TIMEOUT)
        assert lease["session_timeout_ms"] == 5000, lease

        lease_key = find_lease_object_key(SHARED_UUID_WRITER_SESSION_TIMEOUT)
        assert lease_key is not None, "The lease file of the table was not found"

        fake_leader_id = "long-session-timeout-leader"
        fake_lease = (
            f'{{"version":1,"leader_id":"{fake_leader_id}","timestamp":{int(time.time())},'
            f'"sequence":1,"session_timeout_ms":15000}}'
        ).encode()
        put_time = time.monotonic()
        cluster.minio_client.put_object(
            cluster.minio_bucket, lease_key, io.BytesIO(fake_lease), len(fake_lease)
        )

        deadline = put_time + 90
        while read_lease(SHARED_UUID_WRITER_SESSION_TIMEOUT)["leader_id"] == fake_leader_id:
            assert time.monotonic() < deadline, "node1 never reclaimed the foreign lease"
            time.sleep(0.25)
        reclaim_delay = time.monotonic() - put_time

        # The first observation is after the put; leave a second for scheduling and rounding.
        assert reclaim_delay >= 14, (
            f"node1 claimed a lease written with a 15 s session timeout after {reclaim_delay:.1f} s"
        )

        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1)")
    finally:
        try:
            node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        except Exception:
            pass


SHARED_UUID_LEASE_READ_FAILURE = "12345678-abcd-abcd-abcd-12345678ab69"


def test_failure_to_read_lease_is_not_a_takeover(started_cluster):
    """
    A lease that cannot be parsed is corrupted, and a node takes it over at once, without waiting for
    it to expire. Only an error of the parser may be treated this way. Parsing a valid lease allocates,
    and a memory limit hit there used to be taken for corruption as well: the follower tried to claim
    the lease of a healthy leader at once. If that write got ahead of the next renewal of the leader,
    the leader kept accepting writes until its next heartbeat, next to the new one.

    The failpoint fails the next parsing of a lease on the follower like such an allocation. The
    follower must count it as a failed heartbeat, stay a follower, and leave the lease to the leader.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_lease_read_failure"
    uuid = SHARED_UUID_LEASE_READ_FAILURE
    failpoint = "merge_tree_leader_election_fail_parsing_lease"

    def heartbeat_errors(node):
        return int(
            node.query(
                "SELECT sum(value) FROM system.events WHERE event = 'MergeTreeLeaderElectionHeartbeatErrors'"
            ).strip()
        )

    try:
        create_table_on_first_node(node1, table, uuid)
        wait_for_leader([node1], table_name=table)
        attach_table_on_second_node(node2, table, uuid)
        leader_id = read_lease(uuid)["leader_id"]

        errors_before = heartbeat_errors(node2)
        node2.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        assert _wait_until(lambda: heartbeat_errors(node2) > errors_before, timeout=60), (
            "The follower did not report a failed heartbeat: it took the failure for a corrupted lease"
        )

        # The lease is still the one of the leader, which keeps renewing it. A lease taken over by the
        # follower would have another `leader_id`, and its `sequence` would start again.
        lease = read_lease(uuid)
        assert lease["leader_id"] == leader_id, lease
        sequence = lease["sequence"]
        assert _wait_until(lambda: read_lease(uuid)["sequence"] >= sequence + 2), (
            f"The leader stopped renewing its lease: {read_lease(uuid)}"
        )
        assert read_lease(uuid)["leader_id"] == leader_id

        leader, _ = wait_for_leader([node1, node2], table_name=table)
        assert leader is node1, f"The leadership moved to {leader.name}"
    finally:
        for node in (node1, node2):
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_FOLLOWER_QUERY_KEEPS_PARTS = "12345678-abcd-abcd-abcd-12345678ab67"
SHARED_UUID_REUSED_PART_NAME = "12345678-abcd-abcd-abcd-12345678ab65"
SHARED_UUID_REUSED_PART_NAME_WITHOUT_CHECKSUMS = "12345678-abcd-abcd-abcd-12345678ab66"
SHARED_UUID_REUSED_PART_NAME_STATISTICS = "12345678-abcd-abcd-abcd-12345678ab68"

# A longer heartbeat than in `TABLE_SETTINGS`: the tests below need the leader to stay the leader while a
# query on the follower is paused, and a write is refused once the lease was not renewed for two heartbeats.
READERS_TABLE_SETTINGS = (
    "storage_policy = 's3', "
    "leader_election = true, "
    "leader_election_heartbeat_interval = 2, "
    "leader_election_session_timeout = 6"
)

# The cleanup thread looks at the outdated parts every second and removes them at once, so a part that
# stays is kept by something else than its lifetime.
FAST_CLEANUP_SETTINGS = (
    "old_parts_lifetime = 0, "
    "cleanup_delay_period = 1, "
    "cleanup_delay_period_random_add = 0, "
    "max_cleanup_delay_period = 1, "
    "cleanup_thread_preferred_points_per_iteration = 0"
)


def part_directories_on_storage(uuid):
    """The directories of parts that the table still has on the `plain_rewritable` disk, including the
    temporary ones (`delete_tmp_<part>`), which have the name of a part at the end.

    `system.parts` does not show the parts that are being removed, so it says nothing about the storage.
    """
    names = []
    for _, content in directory_paths_on_storage():
        components = content.rstrip("/").split("/")
        if (
            len(components) >= 2
            and components[-2] == uuid
            and re.search(r"_\d+_\d+_\d+(_\d+)?$", components[-1])
        ):
            names.append(components[-1])
    return sorted(names)


def part_objects(uuid, part_name):
    """The S3 objects of a part directory, empty if the directory is gone."""
    prefix = find_part_object_key_prefix(uuid, part_name)
    if prefix is None:
        return []
    return [
        obj.object_name
        for obj in cluster.minio_client.list_objects(
            cluster.minio_bucket, prefix, recursive=True
        )
    ]


def test_follower_query_keeps_outdated_parts(started_cluster):
    """
    The leader does not see the queries of the other nodes, so it used to remove the source parts of a
    merge `old_parts_lifetime` after the merge, also from under a query on a follower that was still
    reading them.

    Every node that is not the leader now keeps a reader file next to the lease, which tells the leader
    how recent its set of parts is and which outdated parts its queries still hold. A query on the
    follower is paused in the middle of a read (after `PREWHERE` has read `y` of the first block, before
    anything of `x` is opened), the leader merges the parts it reads and has nothing else to wait for
    (`old_parts_lifetime = 0`), and the parts must stay on the storage until the query has finished, with
    its exact result. After that they must be removed.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_follower_query_keeps_parts"
    uuid = SHARED_UUID_FOLLOWER_QUERY_KEEPS_PARTS
    failpoint = "merge_tree_readers_chain_pause_before_next_reader"
    try:
        for statement, node in (("CREATE", node1), ("ATTACH", node2)):
            node.query(
                f"""
                {statement} TABLE {table} UUID '{uuid}' (x UInt64, y UInt64)
                ENGINE = MergeTree ORDER BY x
                SETTINGS {READERS_TABLE_SETTINGS}, {FAST_CLEANUP_SETTINGS}
                """
            )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"SYSTEM STOP MERGES {table}")
        leader.query(f"INSERT INTO {table} SELECT number + 1, number FROM numbers(1000)")
        leader.query(f"INSERT INTO {table} SELECT number + 1001, number FROM numbers(1000)")
        # `y` is not in the primary key, so the condition does not prune any part, including the one with
        # the probe row of `wait_for_leader`: the query holds every part that the merge below replaces.
        query = f"SELECT sum(x), sum(y), count() FROM {table} PREWHERE y >= 0"
        expected = leader.query(query)
        source_parts = leader.query(
            f"SELECT name FROM system.parts WHERE table = '{table}' AND active ORDER BY name"
        ).split()
        assert len(source_parts) >= 2, source_parts

        def follower_active_parts():
            return follower.query(
                f"SELECT name FROM system.parts WHERE table = '{table}' AND active ORDER BY name"
            ).split()

        assert _wait_until(lambda: follower_active_parts() == source_parts), (
            f"The follower never saw the parts of the leader: {follower_active_parts()}"
        )

        result = {}

        def run_query():
            try:
                result["value"] = follower.query(
                    query,
                    settings={
                        "max_threads": 1,
                        "remote_filesystem_read_prefetch": 0,
                        "allow_prefetched_read_pool_for_remote_filesystem": 0,
                    },
                    timeout=300,
                )
            except Exception as e:
                result["error"] = str(e)

        follower.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        thread = threading.Thread(target=run_query)
        thread.start()
        try:
            follower.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)

            leader.query(f"SYSTEM START MERGES {table}")
            leader.query(f"OPTIMIZE TABLE {table} FINAL")
            merged_parts = leader.query(
                f"SELECT name FROM system.parts WHERE table = '{table}' AND active"
            ).split()
            assert len(merged_parts) == 1, merged_parts

            # Once the follower has the merged part, the source parts are outdated for it as well, and only
            # its paused query still holds them. The wait below is longer than the session timeout: the
            # reader file of a live node does not expire.
            assert _wait_until(lambda: follower_active_parts() == merged_parts), (
                f"The follower never saw the merged part: {follower_active_parts()}"
            )
            time.sleep(10)

            for part in source_parts:
                assert part_objects(uuid, part), (
                    f"Part {part} was removed from the storage while a query on the follower reads it"
                )
            kept = leader.query(
                f"SELECT name, removal_state FROM system.parts WHERE table = '{table}' AND NOT active ORDER BY name"
            )
            assert [line.split("\t")[0] for line in kept.splitlines()] == source_parts, kept
            assert all("other servers" in line for line in kept.splitlines()), kept
        finally:
            follower.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            thread.join(timeout=300)

        assert "error" not in result, result["error"]
        assert result["value"] == expected, (result, expected)

        # Nothing holds the source parts anymore.
        assert _wait_until(
            lambda: leader.query(
                f"SELECT count() FROM system.parts WHERE table = '{table}' AND NOT active"
            ).strip()
            == "0"
        ), "The source parts were not removed after the query on the follower had finished"
        # `system.parts` stops showing a part when the cleanup takes it, before its files are removed.
        for part in source_parts:
            assert _wait_until(
                lambda part=part: not part_objects(uuid, part)
            ), f"The objects of part {part} are left on the storage"
    finally:
        for node in (node1, node2):
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


@pytest.mark.parametrize("scenario", ["columns", "without_checksums", "statistics"])
def test_follower_query_does_not_read_reused_part_name(started_cluster, scenario):
    """
    A node whose reader file expired (here its heartbeat is paused) is not waited for, so the leader may
    remove a part that a query of that node still holds. Block numbers restart when the table is empty
    and the leader restarts, so another part can then get the same name. The query opens the files of a
    part by the name of its directory, and it used to open the files of the new part for the columns it
    had not read yet: with `PREWHERE` it returned `x` of the old part next to `y` of the new one.

    The storage of a part is now bound to its directory, so the query must either return its original
    row or fail, and never return a mix. The follower must also load the part that replaced the old one,
    which has another number of rows.

    The directory is identified by the key prefix of its files, not by a particular file. In the second
    variant the old part has no `checksums.txt` (it is optional for `MergeTree`), which used to leave it
    without an identity: neither bound, nor replaced on the follower.

    In the third variant the query holds the old part while it is being planned, and has not loaded the
    column statistics of the part yet: they are read from `statistics.packed` on first use. The query used
    to load the statistics of the new part, which do not contain `y = 10`, and to drop the old part by them:
    it returned no rows.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    leader, follower = node1, node2
    without_checksums = scenario == "without_checksums"
    table = "test_reused_part_name" + ("" if scenario == "columns" else "_" + scenario)
    keys_table = table + "_keys"
    uuid = {
        "columns": SHARED_UUID_REUSED_PART_NAME,
        "without_checksums": SHARED_UUID_REUSED_PART_NAME_WITHOUT_CHECKSUMS,
        "statistics": SHARED_UUID_REUSED_PART_NAME_STATISTICS,
    }[scenario]
    pause_read = "merge_tree_readers_chain_pause_before_next_reader"
    pause_heartbeat = "merge_tree_leader_election_pause_heartbeat"
    # In the variant without `checksums.txt` the files of the part must be separate objects: a part in packed
    # storage keeps them all in `data.packed`. The other variants take the storage that the defaults give.
    storage_settings = ", min_bytes_for_full_part_storage = 0" if without_checksums else ""
    definition = f"""
        TABLE {table} UUID '{uuid}' (x UInt64, y UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS {READERS_TABLE_SETTINGS}, {FAST_CLEANUP_SETTINGS}, min_bytes_for_wide_part = 0,
            auto_statistics_types = 'basic', prewarm_statistics_cache = 0{storage_settings}
        """

    if scenario == "statistics":
        # The set of the keys is built while the query is being planned, after the query has taken the parts
        # of the table and before it prunes them by their statistics. The subquery reads a local table and
        # stops between its two readers, so the main query stops there as well. The statistics of every
        # part are loaded for pruning, regardless of the size of the part.
        query = f"SELECT x, y FROM {table} WHERE x IN (SELECT k FROM {keys_table} PREWHERE v >= 0) AND y = 10"
        query_settings = {
            "use_statistics_for_part_pruning": 1,
            "min_marks_per_part_to_load_statistics": 0,
            "use_index_for_in_with_subqueries": 1,
        }
    else:
        # The query has read `x` and stops before it opens the files of `y`.
        query = f"SELECT x, y FROM {table} PREWHERE x = 1"
        query_settings = {}

    def insert_when_leader(values):
        """Without the probe insert of `wait_for_leader`: the first part must be the one with the data."""
        deadline = time.monotonic() + 90
        while True:
            try:
                leader.query(f"INSERT INTO {table} VALUES {values}")
                return
            except Exception as e:
                if "TABLE_IS_READ_ONLY" not in str(e):
                    raise
            assert time.monotonic() < deadline, f"{leader.name} did not become the leader"
            time.sleep(1)

    def active_parts(node):
        return node.query(
            f"SELECT name FROM system.parts WHERE table = '{table}' AND active"
        ).split()

    try:
        # The follower attaches the table only after the part is written, so that it loads the part
        # as it is on the storage at that moment.
        leader.query(f"CREATE {definition}")
        insert_when_leader("(1, 10)")
        assert active_parts(leader) == ["all_1_1_0"]
        old_prefix = find_part_object_key_prefix(uuid, "all_1_1_0")
        assert old_prefix is not None

        if without_checksums:
            # The removal of a missing object succeeds, so the presence of the object is checked first.
            cluster.minio_client.stat_object(cluster.minio_bucket, old_prefix + "checksums.txt")
            cluster.minio_client.remove_object(cluster.minio_bucket, old_prefix + "checksums.txt")

        follower.query(f"ATTACH {definition}")
        assert _wait_until(lambda: follower.query(f"SELECT count() FROM {table}").strip() == "1")

        if scenario == "statistics":
            follower.query(
                f"CREATE TABLE {keys_table} (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k "
                "SETTINGS min_bytes_for_wide_part = 0"
            )
            follower.query(f"INSERT INTO {keys_table} VALUES (1, 1)")

        result = {}

        def run_query():
            try:
                result["value"] = follower.query(
                    query,
                    settings={
                        "max_threads": 1,
                        "remote_filesystem_read_prefetch": 0,
                        "allow_prefetched_read_pool_for_remote_filesystem": 0,
                        **query_settings,
                    },
                    timeout=300,
                )
            except Exception as e:
                result["error"] = str(e)

        follower.query(f"SYSTEM ENABLE FAILPOINT {pause_read}")
        thread = threading.Thread(target=run_query)
        thread.start()
        try:
            follower.query(f"SYSTEM WAIT FAILPOINT {pause_read} PAUSE", timeout=60)

            # The follower stops rewriting its reader file, and cannot take the lease over while the leader restarts.
            follower.query(f"SYSTEM ENABLE FAILPOINT {pause_heartbeat}")

            # Once the reader file has expired, the leader removes the truncated part, and then the empty part
            # that covered it. `system.parts` stops showing a part when the cleanup takes it, before its files
            # are removed, and a leader restarted in between would load what is left and not reuse the name.
            leader.query(f"TRUNCATE TABLE {table}")
            assert _wait_until(
                lambda: leader.query(
                    f"SELECT count() FROM system.parts WHERE table = '{table}'"
                ).strip()
                == "0"
                and not part_directories_on_storage(uuid),
                timeout=120,
            ), "The leader did not remove the parts kept by a node whose reader file has expired"

            leader.restart_clickhouse()
            insert_when_leader("(2, 20), (3, 30)")

            # The name is reused on the storage by a new directory. Usually it is the part of the insert above.
            # If the leader lost the lease between publishing a part and committing it, that attempt failed and
            # left its directory under this name, and the retry wrote the same rows to the next part.
            new_prefix = find_part_object_key_prefix(uuid, "all_1_1_0")
            assert new_prefix is not None and new_prefix != old_prefix, (
                "The name of the removed part was not reused, so the test checks nothing"
            )

            # The follower loads the new directory under the old name, with its own number of rows.
            assert _wait_until(
                lambda: follower.query(
                    f"SELECT rows FROM system.parts WHERE table = '{table}' AND name = 'all_1_1_0' AND active"
                ).strip()
                == "2"
            ), "The follower never loaded the part that replaced the removed one"
            assert follower.query(f"SELECT DISTINCT x, y FROM {table} ORDER BY x") == "2\t20\n3\t30\n"
        finally:
            follower.query(f"SYSTEM DISABLE FAILPOINT {pause_read}")
            thread.join(timeout=300)

        assert "\t20" not in result.get("value", "") and "\t30" not in result.get("value", ""), (
            f"The query combined the columns of two different parts: {result}"
        )
        if "error" in result:
            assert "DATA_PART_CHANGED_ON_SHARED_STORAGE" in result["error"], result["error"]
        else:
            assert result["value"] == "1\t10\n", result
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for failpoint in (pause_read, pause_heartbeat):
                try:
                    node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
                except Exception:
                    pass
            for table_to_drop in (table, keys_table):
                try:
                    node.query(f"DROP TABLE IF EXISTS {table_to_drop} SYNC")
                except Exception:
                    pass


SHARED_UUID_MUTATIONS = "12345678-abcd-abcd-abcd-12345678ab70"


def test_mutations_run_on_leader_and_continue_after_failover(started_cluster):
    """Mutations run on the leader, and the next leader finishes what the previous one left.

    The disks of the policy have hard links enabled (the default of `plain_rewritable`), and the
    parts of the table are wide, so a mutation links the files it does not change. The links are
    stored on the shared storage, and only the leader adds and removes them: it removes a source
    part without the blobs that a mutated part links, also the parts that the previous leader
    made, because it lists the storage when it takes over. The entry of a mutation is a file on
    the shared storage: a node that takes over loads the entries of the previous leader, finishes
    the ones that are not done, and gives its own mutations the versions above them.
    """
    table = "test_mutations"
    for node in (node1, node2):
        ensure_node_up(node)
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")

    # The source parts are removed soon, so that the blobs they share with the mutated parts
    # outlive them within the test.
    settings = (
        f"{TABLE_SETTINGS}, min_bytes_for_wide_part = 0,"
        " min_bytes_for_full_part_storage = 0, old_parts_lifetime = 1,"
        " cleanup_delay_period = 1, max_cleanup_delay_period = 1,"
        " cleanup_delay_period_random_add = 0"
    )

    def rows(node):
        return node.query(f"SELECT count(), sum(y) FROM {table} WHERE x > 0").strip()

    def blob_of_column_x(node):
        """The blob of the file of the column `x` in the active part with the rows of the test."""
        return node.query(
            f"SELECT remote_path FROM system.remote_data_paths"
            f" WHERE position(local_path, '{SHARED_UUID_MUTATIONS}') > 0"
            f" AND endsWith(local_path, '/' || (SELECT name FROM system.parts"
            f" WHERE database = currentDatabase() AND table = '{table}' AND active"
            f" AND partition_id = '1') || '/x.bin')"
        ).strip()

    def has_no_outdated_parts(node):
        """Whether the only directories of parts on the storage are the ones of the active parts.

        A part that is being removed is not shown in `system.parts` anymore, so this looks at
        the directories on the disk.
        """
        directory = f"extract(local_path, '{SHARED_UUID_MUTATIONS}/([^/]+)/')"
        return (
            node.query(
                f"SELECT count() FROM (SELECT DISTINCT {directory} AS directory"
                f" FROM system.remote_data_paths"
                f" WHERE position(local_path, '{SHARED_UUID_MUTATIONS}/') > 0)"
                f" WHERE directory != '' AND directory NOT IN (SELECT name FROM system.parts"
                f" WHERE database = currentDatabase() AND table = '{table}' AND active)"
            ).strip()
            == "0"
        )

    try:
        # The rows with `x = 0` that `wait_for_leader` inserts go to another partition, so the
        # rows of the test are in one part that is changed only by the mutations, not by a merge.
        node1.query(
            f"CREATE TABLE {table} UUID '{SHARED_UUID_MUTATIONS}' (x UInt64, y UInt64)"
            f" ENGINE = MergeTree PARTITION BY x > 0 ORDER BY x SETTINGS {settings}"
        )
        node2.query(
            f"ATTACH TABLE {table} UUID '{SHARED_UUID_MUTATIONS}' (x UInt64, y UInt64)"
            f" ENGINE = MergeTree PARTITION BY x > 0 ORDER BY x SETTINGS {settings}"
        )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} SELECT number + 1, number + 1 FROM numbers(10)")
        blob_of_source_part = blob_of_column_x(leader)
        assert blob_of_source_part
        leader.query(
            f"ALTER TABLE {table} UPDATE y = y + 100 WHERE x > 0 SETTINGS mutations_sync = 1"
        )
        assert rows(leader) == "10\t1055"
        # The mutation does not change the column `x`: its file in the new part is a hard link.
        assert blob_of_column_x(leader) == blob_of_source_part

        # The leader removes the source part, and the blob stays for the part that links it.
        assert _wait_until(lambda: has_no_outdated_parts(leader)), (
            "The leader did not remove the source part of the mutation"
        )
        assert blob_of_column_x(leader) == blob_of_source_part
        assert rows(leader) == "10\t1055"
        assert _wait_until(lambda: rows(follower) == "10\t1055"), (
            f"The follower does not see the result of the mutation: {rows(follower)}"
        )

        error = follower.query_and_get_error(f"ALTER TABLE {table} DELETE WHERE x = 1")
        assert "TABLE_IS_READ_ONLY" in error, error

        # The leader accepts a mutation and does not get to run it.
        leader.query(f"SYSTEM STOP MERGES {table}")
        leader.query(f"ALTER TABLE {table} DELETE WHERE x = 1")
        assert (
            leader.query(
                f"SELECT count() FROM system.mutations"
                f" WHERE database = currentDatabase() AND table = '{table}' AND NOT is_done"
            ).strip()
            == "1"
        )
        assert rows(leader) == "10\t1055"
        leader.stop_clickhouse()

        assert _wait_until(lambda: rows(follower) == "9\t954"), (
            "The node that took over did not finish the mutation of the previous leader:"
            f" {rows(follower)}"
        )

        blob_of_source_part = blob_of_column_x(follower)
        follower.query(
            f"ALTER TABLE {table} UPDATE y = 0 WHERE x = 2 SETTINGS mutations_sync = 1"
        )
        assert rows(follower) == "9\t852"
        assert blob_of_column_x(follower) == blob_of_source_part
        assert (
            follower.query(
                f"SELECT count(), countIf(is_done) FROM system.mutations"
                f" WHERE database = currentDatabase() AND table = '{table}'"
            ).strip()
            == "3\t3"
        )

        # The new leader has counted the links by its own listing of the storage: it removes
        # the parts of the previous leader and its own ones without the blob that is still linked.
        assert _wait_until(lambda: has_no_outdated_parts(follower)), (
            "The new leader did not remove the source parts of the mutations"
        )
        assert (
            follower.query(
                f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1"
            ).strip()
            == "1"
        )
        assert rows(follower) == "9\t852"

        leader.start_clickhouse()
        assert _wait_until(lambda: rows(leader) == "9\t852"), (
            f"The restarted node does not see the mutations of the new leader: {rows(leader)}"
        )
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_VOLUME_PRIORITIES = "12345678-abcd-abcd-abcd-12345678ab72"

VOLUME_PRIORITIES_CONFIG_PATH = (
    "/etc/clickhouse-server/config.d/storage_policy_volume_priorities.xml"
)


def volume_priorities_config(main_priority, move_priority):
    """The policy of `configs/config.d/storage_policy_volume_priorities.xml` with the given priorities."""
    return f"""<clickhouse>
    <storage_configuration>
        <policies>
            <s3_volume_priorities>
                <volumes>
                    <main>
                        <disk>s3</disk>
                        <volume_priority>{main_priority}</volume_priority>
                    </main>
                    <move>
                        <disk>s3_move</disk>
                        <volume_priority>{move_priority}</volume_priority>
                    </move>
                </volumes>
            </s3_volume_priorities>
        </policies>
    </storage_configuration>
</clickhouse>
"""


def test_lease_stays_on_its_disk_when_volume_priorities_change(started_cluster):
    """
    The lease of a table is kept on one disk of its storage policy, and it used to be the first
    disk of the policy. The order of the disks in a policy follows the priorities of the volumes,
    a configuration reload may change them, and a table that is attached keeps the policy it was
    attached with, while a table that is attached later takes the new one. So after a rolling
    change of the priorities, a node that had attached the table again kept a second lease on the
    other disk, and both nodes accepted writes.

    The deduplication log is one for the table too, and it was on the first disk of the policy
    as well: the node that took over with the other order of the disks started an empty log and
    inserted a block that the previous leader had inserted already.
    """
    ensure_node_up(node1)
    ensure_node_up(node2)
    table = "test_lease_volume_priorities"
    uuid = SHARED_UUID_VOLUME_PRIORITIES
    definition = f"""
        {table} UUID '{uuid}' (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS storage_policy = 's3_volume_priorities', leader_election = true,
            leader_election_heartbeat_interval = 1, leader_election_session_timeout = 5,
            non_replicated_deduplication_window = 100
        """

    def volumes_in_policy_order(node):
        return node.query(
            "SELECT volume_name FROM system.storage_policies"
            " WHERE policy_name = 's3_volume_priorities' ORDER BY volume_priority"
        ).split()

    def lease_objects(disk_prefix):
        """The lease of the table and the reader objects next to it under the prefix of a disk."""
        return [
            obj.object_name
            for obj in cluster.minio_client.list_objects(
                cluster.minio_bucket, disk_prefix, recursive=True
            )
            if f"/{uuid}/leader_election" in obj.object_name
        ]

    def rows(node):
        return node.query(f"SELECT x FROM {table} WHERE x > 0 ORDER BY x").split()

    try:
        node1.query(f"CREATE TABLE {definition}")
        wait_for_leader([node1], table_name=table)
        node1.query(f"INSERT INTO {table} VALUES (1)")
        node2.query(f"ATTACH TABLE {definition}")
        leader, _ = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1

        # The rolling change: the same new configuration on both nodes.
        for node in (node1, node2):
            assert volumes_in_policy_order(node) == ["main", "move"]
            node.replace_config(
                VOLUME_PRIORITIES_CONFIG_PATH,
                volume_priorities_config(main_priority=2, move_priority=1),
            )
            node.query("SYSTEM RELOAD CONFIG")
            assert volumes_in_policy_order(node) == ["move", "main"]

        # The table of `node1` keeps the policy it was attached with, and `node2` takes the new one.
        node2.query(f"DETACH TABLE {table} SYNC")
        node2.query(f"ATTACH TABLE {table}")

        # A node registers as a reader next to the lease while it attaches the table, so the
        # objects tell where `node2` keeps the lease now: on the same disk as `node1`.
        assert lease_objects("data_move/") == []
        assert any(
            name.endswith(f"/{uuid}/leader_election") for name in lease_objects("data/")
        )
        leader, _ = wait_for_leader([node1, node2], table_name=table)
        assert leader == node1
        node1.query(f"INSERT INTO {table} VALUES (2)")

        # `node2` takes over the same lease, and it finds the deduplication log of `node1`.
        node1.query(f"DETACH TABLE {table} SYNC")
        wait_for_leader([node2], table_name=table)
        node2.query(f"INSERT INTO {table} VALUES (1)")
        assert rows(node2) == ["1", "2"]

        # `node1` takes the new policy now as well, and it joins as a follower of that lease.
        node1.query(f"ATTACH TABLE {table}")
        leader, _ = wait_for_leader([node1, node2], table_name=table)
        assert leader == node2
        assert lease_objects("data_move/") == []
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
                node.replace_config(
                    VOLUME_PRIORITIES_CONFIG_PATH,
                    volume_priorities_config(main_priority=1, move_priority=2),
                )
                node.query("SYSTEM RELOAD CONFIG")
            except Exception:
                pass
            # A table that the failed test left detached is attached again at the next start of the server.
            try:
                node.query(f"ATTACH TABLE {table}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_LATE_PUBLICATION = "12345678-abcd-abcd-abcd-12345678ab73"


def test_late_publication_by_former_leader_is_refused(started_cluster):
    """A part that a former leader publishes late does not appear next to the parts of the new leader.

    A leader checks its lease before it publishes a part, but the request that renames the temporary
    directory to the name of the part can reach the object storage after another node has taken the
    lease over and has listed the table. The result of a merge then appeared next to what the new
    leader had made of its source parts. A mutation of them gives parts that neither cover the
    merged part nor are covered by it, and the table could not be loaded any more.

    A rename under the shared path replaces the `prefix.path` object of the directory only if it is
    the object that the node has read, and a node that takes over renames the temporary directories
    that it has listed, so the object storage refuses the late publication.

    The `plain_object_storage_pause_before_conditional_directory_rename` failpoint holds the merge
    of the leader between its lease check and the request, and
    `merge_tree_leader_election_pause_heartbeat` lets its lease expire meanwhile.
    """
    table = "test_late_publication"
    pause_rename = "plain_object_storage_pause_before_conditional_directory_rename"
    pause_heartbeat = "merge_tree_leader_election_pause_heartbeat"
    for node in (node1, node2):
        ensure_node_up(node)
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")

    def rows(node):
        return node.query(f"SELECT count(), sum(y) FROM {table} WHERE x > 0").strip()

    optimize_thread = None
    try:
        # The rows with `x = 0` that `wait_for_leader` inserts go to another partition.
        for node, verb in ((node1, "CREATE"), (node2, "ATTACH")):
            node.query(
                f"{verb} TABLE {table} UUID '{SHARED_UUID_LATE_PUBLICATION}' (x UInt64, y UInt64)"
                f" ENGINE = MergeTree PARTITION BY x > 0 ORDER BY x SETTINGS {TABLE_SETTINGS}"
            )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]

        leader.query(f"INSERT INTO {table} VALUES (1, 1)")
        leader.query(f"INSERT INTO {table} VALUES (2, 2)")

        # The merge of the two parts stops right before the request that publishes its result.
        leader.query(f"SYSTEM ENABLE FAILPOINT {pause_rename}")

        def run_optimize():
            try:
                leader.query(f"OPTIMIZE TABLE {table} PARTITION ID '1' FINAL", timeout=300)
            except Exception as e:
                logging.info(f"OPTIMIZE on the former leader: {e}")

        optimize_thread = threading.Thread(target=run_optimize)
        optimize_thread.start()
        leader.query(f"SYSTEM WAIT FAILPOINT {pause_rename} PAUSE", timeout=120)

        # The lease of the leader expires, and the other node takes it over. It does not know the
        # result of the merge, so its mutation rewrites the source parts.
        leader.query(f"SYSTEM ENABLE FAILPOINT {pause_heartbeat}")
        new_leader, _ = wait_for_leader([follower], table_name=table)
        assert new_leader is follower
        follower.query(
            f"ALTER TABLE {table} UPDATE y = y + 100 WHERE x > 0 SETTINGS mutations_sync = 1"
        )
        assert rows(follower) == "2\t203"

        # The request of the former leader reaches the storage only now.
        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_rename}")
        optimize_thread.join(timeout=300)
        assert not optimize_thread.is_alive(), "The merge of the former leader did not end"
        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_heartbeat}")

        # The table is loaded from the storage again: it has the parts of the mutation and nothing
        # that intersects them.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert rows(leader) == "2\t203"
        leader.query(f"OPTIMIZE TABLE {table} PARTITION ID '1' FINAL")
        assert rows(leader) == "2\t203"
        assert _wait_until(lambda: rows(followers[0]) == "2\t203"), (
            f"The follower does not see the parts of the leader: {rows(followers[0])}"
        )
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for failpoint in (pause_rename, pause_heartbeat):
                try:
                    node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
                except Exception:
                    pass
        if optimize_thread is not None:
            optimize_thread.join(timeout=300)
        for node in (node1, node2):
            # A table that the failed test left detached is attached again at the next start of the server.
            try:
                node.query(f"ATTACH TABLE {table}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_LATE_ATTACH = "12345678-abcd-abcd-abcd-12345678ab74"


def test_repeated_attach_does_not_accept_late_attach_by_former_leader(started_cluster):
    """An `ATTACH PART` repeated on the new leader does not make the late request of the former leader acceptable.

    `ATTACH PART` gives the directory of the detached part the name `attaching_...` and publishes the
    part from it. The object storage refuses the publication if the directory has another name by
    then, but it compares the contents of the object that keeps the name, not its history. A node
    that takes the lease over gives the directory the name of the part back, so that the command can
    be repeated. With `attaching_<part>` the repeated command brought the former name back, and the
    request of the former leader, which had the block number that the new leader had given to an
    `INSERT` meanwhile, was accepted: two directories had the name of one part.

    The name has the leadership epoch of the command, so it does not come back.

    The table is on a disk without hard links. With them `DETACH PART` makes the directory of the
    detached part with a list of its files, and `ATTACH PART` writes a file with another key there
    every time, so the contents of the object differ anyway.

    The `plain_object_storage_pause_before_conditional_directory_rename` failpoint holds an `ATTACH`
    before each of its two requests: the one that gives the name `attaching_...` and the one that
    publishes the part.
    """
    table = "test_late_attach"
    table_settings = TABLE_SETTINGS.replace("storage_policy = 's3'", "storage_policy = 's3_no_hard_links'")
    assert table_settings != TABLE_SETTINGS
    pause_rename = "plain_object_storage_pause_before_conditional_directory_rename"
    pause_heartbeat = "merge_tree_leader_election_pause_heartbeat"
    for node in (node1, node2):
        ensure_node_up(node)
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")

    def rows(node):
        return node.query(f"SELECT count(), sum(y) FROM {table} WHERE x > 0").strip()

    def detached(node):
        return node.query(
            f"SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '{table}'"
        ).split()

    def start_attach_held_before_publication(node, part, errors):
        """Starts `ATTACH PART` and returns when it is held before the request that publishes the part."""

        def run_attach():
            try:
                node.query(f"ALTER TABLE {table} ATTACH PART '{part}'", timeout=300)
            except Exception as e:
                errors.append(str(e))

        node.query(f"SYSTEM ENABLE FAILPOINT {pause_rename}")
        thread = threading.Thread(target=run_attach)
        thread.start()
        node.query(f"SYSTEM WAIT FAILPOINT {pause_rename} PAUSE", timeout=120)
        node.query(f"SYSTEM NOTIFY FAILPOINT {pause_rename}")
        node.query(f"SYSTEM WAIT FAILPOINT {pause_rename} PAUSE", timeout=120)
        return thread

    threads = []
    try:
        # The rows with `x = 0` that `wait_for_leader` inserts go to another partition.
        for node, verb in ((node1, "CREATE"), (node2, "ATTACH")):
            node.query(
                f"{verb} TABLE {table} UUID '{SHARED_UUID_LATE_ATTACH}' (x UInt64, y UInt64)"
                f" ENGINE = MergeTree PARTITION BY x > 0 ORDER BY x SETTINGS {table_settings}"
            )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]
        # Only the commands of the test rename directories.
        for node in (node1, node2):
            node.query(f"SYSTEM STOP MERGES {table}")

        leader.query(f"INSERT INTO {table} VALUES (1, 1)")
        part = leader.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '{table}'"
            " AND active AND partition_id = '1'"
        ).strip()
        leader.query(f"ALTER TABLE {table} DETACH PART '{part}'")
        # The largest block number belongs to a part of the table again, so the next number is the
        # same for the leader and for a node that loads the table from the storage.
        leader.query(f"INSERT INTO {table} VALUES (2, 2)")
        assert rows(leader) == "1\t2"

        # The former leader has the name of the new part and is about to publish it.
        leader_errors = []
        threads.append(start_attach_held_before_publication(leader, part, leader_errors))

        # Its lease expires, and the other node takes it over. The first `INSERT` that the new
        # leader accepts gets the block number that the former leader has taken for the part.
        leader.query(f"SYSTEM ENABLE FAILPOINT {pause_heartbeat}")

        def insert_on_follower():
            try:
                follower.query(f"INSERT INTO {table} VALUES (3, 3)")
                return True
            except Exception as e:
                if "TABLE_IS_READ_ONLY" in str(e):
                    return False
                raise

        assert _wait_until(insert_on_follower), "The follower did not take the lease over"
        assert rows(follower) == "2\t5"
        assert detached(follower) == [part], "The takeover did not give the detached part its name back"

        # The new leader repeats the command, and the request of the former leader reaches the
        # storage when the directory has the name `attaching_...` again.
        follower_errors = []
        threads.append(start_attach_held_before_publication(follower, part, follower_errors))

        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_rename}")
        threads[0].join(timeout=300)
        assert not threads[0].is_alive(), "The ATTACH of the former leader did not end"
        assert leader_errors, "The ATTACH of the former leader reported no error"

        follower.query(f"SYSTEM DISABLE FAILPOINT {pause_rename}")
        threads[1].join(timeout=300)
        assert not threads[1].is_alive(), "The ATTACH of the new leader did not end"
        assert not follower_errors, f"The ATTACH of the new leader failed: {follower_errors}"
        assert rows(follower) == "3\t6"
        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_heartbeat}")

        # The table is loaded from the storage again: every row is there once.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert rows(leader) == "3\t6"
        assert detached(leader) == []
        assert _wait_until(lambda: rows(followers[0]) == "3\t6"), (
            f"The follower does not see the parts of the leader: {rows(followers[0])}"
        )
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for failpoint in (pause_rename, pause_heartbeat):
                try:
                    node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
                except Exception:
                    pass
        for thread in threads:
            thread.join(timeout=300)
        for node in (node1, node2):
            # A table that the failed test left detached is attached again at the next start of the server.
            try:
                node.query(f"ATTACH TABLE {table}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass


SHARED_UUID_LATE_FILE_LIST = "12345678-abcd-abcd-abcd-12345678ab75"


def test_late_write_of_file_list_by_former_leader_is_refused(started_cluster):
    """A late request of a former leader that rewrites the list of files of a directory changes nothing.

    On a disk with hard links, the `prefix.path` object of a directory can have the list of its
    files next to its name, and it is rewritten when a file is written to the directory.
    `DETACH PART` makes such a directory, and `ATTACH PART` writes a file to it while it has the
    name `attaching_...`. If that request of the former leader reached the object storage after the
    new leader had attached the part, the directory of the part had the name `attaching_...` again,
    and the rows were gone when the table was loaded from the storage the next time.

    The write replaces the object only if it is the one that the node has read, as a rename does.

    The `plain_object_storage_pause_before_conditional_file_list_write` failpoint holds the
    `ATTACH` of the leader before that request.
    """
    table = "test_late_file_list"
    pause_write = "plain_object_storage_pause_before_conditional_file_list_write"
    pause_heartbeat = "merge_tree_leader_election_pause_heartbeat"
    for node in (node1, node2):
        ensure_node_up(node)
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")

    def rows(node):
        return node.query(f"SELECT count(), sum(y) FROM {table} WHERE x > 0").strip()

    def detached(node):
        return node.query(
            f"SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '{table}'"
        ).split()

    attach_thread = None
    try:
        # The rows with `x = 0` that `wait_for_leader` inserts go to another partition.
        for node, verb in ((node1, "CREATE"), (node2, "ATTACH")):
            node.query(
                f"{verb} TABLE {table} UUID '{SHARED_UUID_LATE_FILE_LIST}' (x UInt64, y UInt64)"
                f" ENGINE = MergeTree PARTITION BY x > 0 ORDER BY x SETTINGS {TABLE_SETTINGS}"
            )
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        follower = followers[0]
        # Only the commands of the test write to the directories of the table.
        for node in (node1, node2):
            node.query(f"SYSTEM STOP MERGES {table}")

        leader.query(f"INSERT INTO {table} VALUES (1, 1)")
        part = leader.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '{table}'"
            " AND active AND partition_id = '1'"
        ).strip()
        leader.query(f"INSERT INTO {table} VALUES (2, 2)")
        leader.query(f"ALTER TABLE {table} DETACH PART '{part}'")
        assert rows(leader) == "1\t2"

        # The `ATTACH` of the leader stops before the request that adds a file to the list of
        # the directory `attaching_...`.
        leader_errors = []

        def run_attach():
            try:
                leader.query(f"ALTER TABLE {table} ATTACH PART '{part}'", timeout=300)
            except Exception as e:
                leader_errors.append(str(e))

        leader.query(f"SYSTEM ENABLE FAILPOINT {pause_write}")
        attach_thread = threading.Thread(target=run_attach)
        attach_thread.start()
        leader.query(f"SYSTEM WAIT FAILPOINT {pause_write} PAUSE", timeout=120)

        # The lease of the leader expires, the other node takes it over and attaches the part.
        leader.query(f"SYSTEM ENABLE FAILPOINT {pause_heartbeat}")
        new_leader, _ = wait_for_leader([follower], table_name=table)
        assert new_leader is follower
        assert detached(follower) == [part], "The takeover did not give the detached part its name back"
        follower.query(f"ALTER TABLE {table} ATTACH PART '{part}'")
        assert rows(follower) == "2\t3"

        # The request of the former leader reaches the storage only now.
        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_write}")
        attach_thread.join(timeout=300)
        assert not attach_thread.is_alive(), "The ATTACH of the former leader did not end"
        assert leader_errors, "The ATTACH of the former leader reported no error"
        leader.query(f"SYSTEM DISABLE FAILPOINT {pause_heartbeat}")

        # The table is loaded from the storage again: the attached part is still a part.
        follower.query(f"DETACH TABLE {table}")
        follower.query(f"ATTACH TABLE {table}")
        leader, followers = wait_for_leader([node1, node2], table_name=table)
        assert rows(leader) == "2\t3"
        assert detached(leader) == []
        assert _wait_until(lambda: rows(followers[0]) == "2\t3"), (
            f"The follower does not see the parts of the leader: {rows(followers[0])}"
        )
    finally:
        for node in (node1, node2):
            try:
                ensure_node_up(node)
            except Exception:
                pass
            for failpoint in (pause_write, pause_heartbeat):
                try:
                    node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
                except Exception:
                    pass
        if attach_thread is not None:
            attach_thread.join(timeout=300)
        for node in (node1, node2):
            # A table that the failed test left detached is attached again at the next start of the server.
            try:
                node.query(f"ATTACH TABLE {table}")
            except Exception:
                pass
            try:
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")
            except Exception:
                pass
