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
        "configs/config.d/storage_policy_volume_priorities.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/config.d/storage_conf.xml",
        "configs/config.d/storage_policy_volume_priorities.xml",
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

        # The failpoint presents another leadership epoch to every check after the admission, so the
        # backup is admitted and fails at a file.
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
        # The destination is pre-created and its leadership awaited, so that the restore is admitted.
        # It holds the probe rows of `wait_for_leader` and has a different UUID, hence the two
        # settings; `x > 0` excludes them.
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


SHARED_UUID_FOLLOWER_QUERY_KEEPS_PARTS = "12345678-abcd-abcd-abcd-12345678ab67"

# A longer heartbeat than in `TABLE_SETTINGS`: the test below needs the leader to stay the leader while a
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

        # The new leader accepts a mutation and does not get to run it, and the other node loads it
        # when it starts as a follower: it applies the mutation in a query that applies the mutations
        # on the fly. Once the leader has killed the mutation, the follower forgets it, and stops
        # applying it.
        new_leader, new_follower = follower, leader

        def rows_on_fly(node):
            return node.query(
                f"SELECT count(), sum(y) FROM {table} WHERE x > 0"
                " SETTINGS apply_mutations_on_fly = 1"
            ).strip()

        new_leader.query(f"SYSTEM STOP MERGES {table}")
        new_leader.query(f"ALTER TABLE {table} UPDATE y = y + 1000 WHERE x = 3")
        assert rows_on_fly(new_leader) == "9\t1852"

        new_follower.start_clickhouse()
        assert _wait_until(lambda: rows(new_follower) == "9\t852"), (
            f"The restarted node does not see the mutations of the new leader: {rows(new_follower)}"
        )
        assert rows_on_fly(new_follower) == "9\t1852"

        new_leader.query(
            f"KILL MUTATION WHERE database = currentDatabase() AND table = '{table}' AND NOT is_done"
        )
        assert rows_on_fly(new_leader) == "9\t852"
        assert _wait_until(lambda: rows_on_fly(new_follower) == "9\t852"), (
            f"The follower keeps applying the killed mutation on the fly: {rows_on_fly(new_follower)}"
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
