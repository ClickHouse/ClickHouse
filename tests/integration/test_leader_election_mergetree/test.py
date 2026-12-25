import logging
import threading
import time

import pytest
from minio.error import S3Error

from helpers.cluster import ClickHouseCluster

logging.basicConfig(level=logging.INFO)

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/config.d/storage_conf.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/config.d/storage_conf.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)
# The feature contract is active/standby failover WITHOUT ClickHouse Keeper, so at
# least one multi-node scenario must run on nodes that have no Keeper configured at
# all — otherwise a hidden dependency on Keeper-backed startup or cleanup paths would
# go unnoticed (every node above starts with `with_zookeeper=True`).
node4_no_keeper = cluster.add_instance(
    "node4_no_keeper",
    main_configs=["configs/config.d/storage_conf.xml"],
    with_minio=True,
    with_zookeeper=False,
    stay_alive=True,
)
node5_no_keeper = cluster.add_instance(
    "node5_no_keeper",
    main_configs=["configs/config.d/storage_conf.xml"],
    with_minio=True,
    with_zookeeper=False,
    stay_alive=True,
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


# UUIDs for the regression tests below — each test uses a unique S3 prefix so it
# can run independently of the others.
SHARED_UUID_FOLLOWER_REFRESH = "12345678-abcd-abcd-abcd-12345678ab05"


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


SHARED_UUID_DROP_CACHES = "12345678-abcd-abcd-abcd-12345678ab34"


def remove_shared_data(uuid):
    """The cleanup that `DROP TABLE` leaves to the operator: removes the directories of the table and its lease."""
    prefixes = []
    for object_name, path in directory_paths_on_storage():
        if uuid in path:
            meta_prefix = object_name[: -len("prefix.path")]
            prefixes += [meta_prefix, meta_prefix.replace("__meta/", "", 1)]
    objects = list(
        cluster.minio_client.list_objects(
            cluster.minio_bucket, "data/", recursive=True
        )
    )
    for obj in objects:
        if uuid in obj.object_name or obj.object_name.startswith(tuple(prefixes)):
            cluster.minio_client.remove_object(cluster.minio_bucket, obj.object_name)


def test_drop_table_removes_cached_blocks(started_cluster):
    """
    `DROP TABLE` keeps the shared data, but not the blocks of the table in the uncompressed cache:
    after the operator removes the data, a table created with the same UUID writes parts with the
    same names, and must not read the blocks of the dropped one.
    """
    ensure_node_up(node1)
    table = "test_drop_caches"

    def insert(values):
        deadline = time.monotonic() + 60
        while True:
            _, error = node1.query_and_get_answer_with_error(
                f"INSERT INTO {table} VALUES {values}"
            )
            if not error:
                return
            assert "TABLE_IS_READ_ONLY" in error and time.monotonic() < deadline, error
            time.sleep(0.5)

    def select(use_uncompressed_cache):
        return node1.query(
            f"SELECT x FROM {table} ORDER BY x",
            settings={
                "use_uncompressed_cache": use_uncompressed_cache,
                "use_columns_cache": 0,
            },
        )

    def part_names():
        return node1.query(
            f"SELECT name FROM system.parts WHERE database = currentDatabase()"
            f" AND table = '{table}' AND active"
        )

    def cached_blocks():
        return int(
            node1.query(
                "SELECT value FROM system.metrics WHERE metric = 'UncompressedCacheCells'"
            )
        )

    try:
        node1.query("SYSTEM DROP UNCOMPRESSED CACHE")
        create_table_on_first_node(node1, table, SHARED_UUID_DROP_CACHES)
        insert("(1), (2), (3)")
        first_part_names = part_names()
        assert select(use_uncompressed_cache=1) == "1\n2\n3\n"
        assert cached_blocks() > 0

        node1.query(f"DROP TABLE {table} SYNC")
        remove_shared_data(SHARED_UUID_DROP_CACHES)

        create_table_on_first_node(node1, table, SHARED_UUID_DROP_CACHES)
        insert("(4), (5), (6)")
        assert part_names() == first_part_names
        assert select(use_uncompressed_cache=0) == "4\n5\n6\n"
        assert select(use_uncompressed_cache=1) == "4\n5\n6\n"
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
        remove_shared_data(SHARED_UUID_DROP_CACHES)
