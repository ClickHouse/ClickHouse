import logging
import time
import re
import json
import threading
import uuid

import pytest
from kazoo.exceptions import NoNodeError

from helpers.cluster import ClickHouseCluster

def _plant_retriable_markers(zk, failed_path, count):
    planted = []
    for i in range(count):
        node_name = f"dummy_{i}.retriable"
        zk.create(f"{failed_path}/{node_name}", b"", makepath=True)
        planted.append(node_name)
    return planted


def _get_failed_znodes_czxid(node, failed_path):
    """Map Keeper child names under `failed_path` to their creation transaction ID (`czxid`)."""
    result = node.query(
        f"SELECT name, czxid FROM system.zookeeper WHERE path = '{failed_path}'"
    ).strip()
    znodes = {}
    for line in result.splitlines():
        if not line:
            continue
        name, czxid = line.split("\t", 1)
        znodes[name] = int(czxid)
    return znodes


def _find_retriable_marker(zk, failed_path, target_file_path, min_retries=1, timeout_s=60):
    for _ in range(timeout_s * 2):
        if zk.exists(failed_path):
            try:
                children = zk.get_children(failed_path)
            except NoNodeError:
                children = []
            for zname in children:
                if not zname.endswith(".retriable"):
                    continue
                try:
                    raw, _ = zk.get(f"{failed_path}/{zname}")
                except NoNodeError:
                    continue
                payload = json.loads(raw.decode())
                if (
                    payload.get("file_path") == target_file_path
                    and int(payload.get("retries", 0)) >= min_retries
                ):
                    return zname, payload
        time.sleep(0.5)
    return None, None


def _wait_s3queue_stopped(node, table, query_timeout_sec=15):
    stopped_marker = (
        f"StorageS3Queue (default.{table}): Background consumption is stopped"
    )
    prev_count = node.count_in_log(stopped_marker)
    node.query(f"SYSTEM STOP {table}", timeout=query_timeout_sec)
    for _ in range(60):
        count = node.count_in_log(stopped_marker)
        if count > prev_count:
            return count
        time.sleep(0.5)
    pytest.fail(f"{table} did not become idle after SYSTEM STOP")

from helpers.s3_queue_common import (
    generate_random_files,
    put_s3_file_content,
    create_table,
    create_mv,
)

@pytest.fixture(scope="module")
def started_cluster():
    cluster = ClickHouseCluster(__file__)
    try:
        cluster.add_instance(
            "instance",
            main_configs=[
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
            ],
            user_configs=["configs/users.xml"],
            with_zookeeper=True,
            with_minio=True,
            with_azurite=True,
            stay_alive=True,
        )
        cluster.add_instance(
            "instance2",
            main_configs=[
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
            ],
            user_configs=["configs/users.xml"],
            with_zookeeper=True,
            with_minio=True,
            stay_alive=True,
        )
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_failed_files_ttl_sec(started_cluster):
    """Test that failed files are automatically removed after TTL expires"""
    node = started_cluster.instances["instance"]

    table_name = f"test_failed_files_ttl_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # Short TTL for testing - 3 seconds
    ttl_sec = 3
    # Short cleanup interval - 2 seconds (default is 60 seconds)
    cleanup_interval_ms = 2000

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "failed_files_ttl_sec": ttl_sec,
            "cleanup_interval_min_ms": cleanup_interval_ms,
            "cleanup_interval_max_ms": cleanup_interval_ms,
            "s3queue_loading_retries": 0,  # Fail immediately without retries
        },
    )

    # Create one valid file to ensure the table is processing
    generate_random_files(
        started_cluster, files_path, 1, start_ind=0, row_num=1
    )

    # Create an invalid CSV file that will fail processing
    # The table expects UInt32 columns, so a string will cause parsing failure
    invalid_csv = b"invalid,data,here\n"
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_file.csv", invalid_csv
    )

    create_mv(node, table_name, dst_table_name)

    def get_failed_files_from_cache():
        result = node.query(
            f"SELECT file_name FROM system.s3queue_metadata_cache "
            f"WHERE zookeeper_path = '{keeper_path}' AND status = 'Failed'"
        ).strip()
        return set(result.split("\n")) if result else set()

    def get_failed_files_from_keeper():
        """Query the actual Keeper /failed/ path to verify znodes exist"""
        failed_path = f"{keeper_path}/failed"
        result = node.query(
            f"SELECT name FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()
        return set(result.split("\n")) if result else set()

    # Wait for the bad file to be marked as failed (up to 60 seconds)
    for _ in range(60):
        failed_files = get_failed_files_from_cache()
        if "bad_file.csv" in failed_files:
            break
        time.sleep(1)

    assert "bad_file.csv" in get_failed_files_from_cache(), "File should be in failed cache"

    # Verify the failed znode exists in Keeper
    failed_znodes = get_failed_files_from_keeper()
    assert len(failed_znodes) > 0, "Failed znode should exist in Keeper"

    logging.info(f"Failed file detected. Waiting for TTL cleanup (TTL={ttl_sec}s)...")

    # Wait for TTL to expire and cleanup to run (TTL + buffer)
    # The cleanup runs periodically, so poll for up to 30 seconds
    ttl_cleanup_succeeded = False
    for attempt in range(30):
        time.sleep(1)
        if attempt >= ttl_sec + 3:  # Start checking after TTL + small buffer
            failed_files_after_ttl = get_failed_files_from_cache()
            failed_znodes_after_ttl = get_failed_files_from_keeper()

            if "bad_file.csv" not in failed_files_after_ttl and len(failed_znodes_after_ttl) == 0:
                logging.info(f"TTL cleanup succeeded after {attempt + 1} seconds")
                ttl_cleanup_succeeded = True
                break

    # Final verification
    assert ttl_cleanup_succeeded, \
        f"TTL cleanup failed after 30s: cache still has {get_failed_files_from_cache()}, " \
        f"keeper has {len(get_failed_files_from_keeper())} znodes"

    # Cleanup
    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_tracked_file_ttl_sec_does_not_expire_failed_files(started_cluster):
    """`tracked_file_ttl_sec` is the retention of the processed set and must not touch the failed set.

    Regression for the failed-set cleanup being driven by the processed-set knobs: the `/failed` sweep
    used to be enabled by `hasTrackedFilesLimit()` and handed `tracked_files_ttl_sec` as its TTL, so a
    table with `failed_files_ttl_sec = 0` still had its terminal failures expired on the processed set's
    schedule. Here only `tracked_file_ttl_sec` is set, so nothing may expire the failed marker.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_tracked_ttl_keeps_failed_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # Short enough that several cleanup runs pass while the test waits.
    tracked_file_ttl_sec = 3
    cleanup_interval_ms = 2000

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            # The processed-set knobs, both set. `tracked_files_limit = 0` leaves the count cap off, so
            # this table's only retention control is a TTL that belongs to `/processed`.
            "tracked_files_limit": 0,
            "tracked_file_ttl_sec": tracked_file_ttl_sec,
            # The failed-set knob, explicitly off: no time-based expiry of terminal failures.
            "failed_files_ttl_sec": 0,
            "cleanup_interval_min_ms": cleanup_interval_ms,
            "cleanup_interval_max_ms": cleanup_interval_ms,
            "s3queue_loading_retries": 0,  # Fail terminally on the first attempt.
        },
    )

    put_s3_file_content(
        started_cluster, f"{files_path}/ok_file.csv", b"1,2,3\n"
    )
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_file.csv", b"invalid,data,here\n"
    )

    create_mv(node, table_name, dst_table_name)

    def terminal_failed_znodes():
        """Map terminal `/failed/<hash>` children (excluding `.retriable` markers) to `czxid`."""
        return {
            name: czxid
            for name, czxid in _get_failed_znodes_czxid(node, f"{keeper_path}/failed").items()
            if not name.endswith(".retriable")
        }

    for _ in range(60):
        if terminal_failed_znodes() and int(node.query(f"SELECT count() FROM {dst_table_name}").strip()) >= 1:
            break
        time.sleep(1)

    before = terminal_failed_znodes()
    assert len(before) == 1, f"Expected one terminal failed znode, got {before}"
    assert int(node.query(f"SELECT count() FROM {dst_table_name}").strip()) >= 1

    # Wait past tracked_file_ttl_sec and confirm a subsequent cleanup sweep actually completed
    # for this table so survival cannot pass due to cleanup never having run.
    time.sleep(tracked_file_ttl_sec + 1)
    sweep_marker = f"StorageObjectStorageQueue({keeper_path}): Node limits check finished"
    sweeps_before = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
    swept = False
    for _ in range(30):
        sweeps_now = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
        if sweeps_now > sweeps_before:
            swept = True
            break
        time.sleep(0.5)
    assert swept, f"Cleanup sweep did not finish after tracked_file_ttl_sec for {keeper_path}"

    after = terminal_failed_znodes()
    assert after == before, (
        f"`tracked_file_ttl_sec` expired a terminal failed file: {before} -> {after}. "
        f"Only `failed_files_ttl_sec` may expire the failed set."
    )
    assert (
        node.query(
            f"SELECT count() FROM system.s3queue_metadata_cache "
            f"WHERE zookeeper_path = '{keeper_path}' AND status = 'Failed'"
        ).strip()
        == "1"
    ), "The cache should still report the file as failed"

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_tracked_files_limit_still_caps_the_failed_set(started_cluster):
    """`tracked_files_limit` remains a count cap on the failed set, as documented.

    The companion to `test_tracked_file_ttl_sec_does_not_expire_failed_files`: decoupling the two TTLs
    deliberately left the count cap alone, so `failed_files_ttl_sec = 0` means "no time-based expiry",
    not "keep every failure forever". Pinning that here keeps the setting's documentation honest.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_failed_count_cap_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    tracked_files_limit = 1
    # Deliberately long: the first sweep is scheduled *after* one interval
    # (`ObjectStorageQueueMetadata::startup` -> `scheduleAfter`), so both files are guaranteed to have
    # failed before any trimming happens. With a short interval the sweep can run while only the first
    # file has failed, and the test would then see one node and "pass" without ever having two.
    cleanup_interval_ms = 30000

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": tracked_files_limit,
            "tracked_file_ttl_sec": 0,
            "failed_files_ttl_sec": 0,
            "cleanup_interval_min_ms": cleanup_interval_ms,
            "cleanup_interval_max_ms": cleanup_interval_ms,
            "s3queue_loading_retries": 0,
        },
    )

    for name in ["bad_one.csv", "bad_two.csv"]:
        put_s3_file_content(
            started_cluster, f"{files_path}/{name}", b"invalid,data,here\n"
        )

    create_mv(node, table_name, dst_table_name)

    def terminal_failed_znodes():
        result = node.query(
            f"SELECT name FROM system.zookeeper WHERE path = '{keeper_path}/failed'"
        ).strip()
        names = result.split("\n") if result else []
        return {name for name in names if not name.endswith(".retriable")}

    # Precondition, and the whole point of the test: the failed set must actually exceed the cap
    # before the sweep runs. Without this the test passes vacuously - one file failed, the count
    # already equals the cap, and nothing was ever trimmed.
    over_cap = False
    for _ in range(60):
        if len(terminal_failed_znodes()) > tracked_files_limit:
            over_cap = True
            break
        time.sleep(1)

    assert over_cap, (
        f"Both files should have failed terminally before the first sweep, "
        f"got {terminal_failed_znodes()}"
    )

    # Now the sweep trims back to the cap.
    converged = False
    for _ in range(90):
        time.sleep(1)
        if len(terminal_failed_znodes()) == tracked_files_limit:
            converged = True
            break

    assert converged, (
        f"Expected the failed set to be capped at {tracked_files_limit}, "
        f"got {terminal_failed_znodes()}"
    )

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_tracked_files_limit_ignores_a_retriable_backlog(started_cluster):
    """A backlog of `.retriable` markers must not evict a terminal failure the cap should keep.

    The count cap sized its removal budget from the raw child count of `/failed`, which holds both
    terminal nodes and `.retriable` markers, while the deletion loop only ever walks terminal nodes -
    markers are excluded on purpose, because deleting one resets the retry counter it carries and a
    file that should have been given up on would be retried forever.

    So the budget was spent on nodes that were never candidates. With the limit at 3, five markers
    and one terminal node, the raw count asked for three removals, the only eligible node was that
    single real failure, and it was deleted while all five markers stayed. The cap was enforced
    against nothing and cost a real failure its record.

    Nothing here is removable - one terminal node is under the limit of three - so a correct sweep
    deletes nothing at all, however many markers sit beside it.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_limit_retriable_backlog_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"

    tracked_files_limit = 3
    retriable_backlog = 5
    cleanup_interval_ms = 3000

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": tracked_files_limit,
            "tracked_file_ttl_sec": 0,
            "failed_files_ttl_sec": 0,
            "cleanup_interval_min_ms": cleanup_interval_ms,
            "cleanup_interval_max_ms": cleanup_interval_ms,
            "s3queue_loading_retries": 0,
        },
    )

    put_s3_file_content(
        started_cluster, f"{files_path}/bad_one.csv", b"invalid,data,here\n"
    )

    create_mv(node, table_name, dst_table_name)

    def failed_znodes():
        return _get_failed_znodes_czxid(node, failed_path)

    def terminal_znodes():
        return {n: c for n, c in failed_znodes().items() if not n.endswith(".retriable")}

    def retriable_znodes():
        return {n for n in failed_znodes() if n.endswith(".retriable")}

    terminal_ready = False
    for _ in range(60):
        if len(terminal_znodes()) == 1:
            terminal_ready = True
            break
        time.sleep(1)

    assert terminal_ready, f"expected one terminal failed node, got {terminal_znodes()}"
    the_terminal_node, the_terminal_czxid = next(iter(terminal_znodes().items()))

    zk = started_cluster.get_kazoo_client("zoo1")
    planted = _plant_retriable_markers(zk, failed_path, retriable_backlog)

    # The raw child count is now 6 against a limit of 3, so a sweep that counts markers believes it
    # must remove three and finds exactly one node it is allowed to touch.
    assert len(failed_znodes()) > tracked_files_limit, (
        "the raw child count must exceed the limit, or this test cannot tell the two behaviours "
        f"apart: {set(failed_znodes())}"
    )

    # Wait deterministically for at least one cleanup sweep after planting the backlog.
    sweep_marker = f"StorageObjectStorageQueue({keeper_path}): Node limits check finished"
    sweeps_before = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
    deadline = time.monotonic() + 10 * cleanup_interval_ms / 1000
    swept = False
    while time.monotonic() < deadline:
        assert terminal_znodes().get(the_terminal_node) == the_terminal_czxid, (
            "the terminal failed node was evicted or recreated by a backlog of .retriable markers "
            "that were never candidates for removal - the cap counted nodes it cannot delete"
        )
        sweeps_now = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
        if sweeps_now > sweeps_before:
            swept = True
            break
        time.sleep(0.5)
    assert swept, f"Cleanup sweep did not finish after planting backlog for {keeper_path}"
    assert terminal_znodes().get(the_terminal_node) == the_terminal_czxid, (
        "the original terminal failed node did not survive the cleanup sweep with its initial czxid"
    )

    assert retriable_znodes() == set(planted), (
        f"the sweep must never touch .retriable markers, got {retriable_znodes()}"
    )

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_failed_files_ttl_ordered_mode_no_cleanup(started_cluster):
    """Test that failed_files_ttl_sec setting does not trigger cleanup in ordered mode.

    In ordered mode, cleanup_failed_files is disabled by design (matching cleanup_processed_files
    pattern), so setting failed_files_ttl_sec has no effect and the periodic cleanup thread
    simply skips the failed files path.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ttl_ordered_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"

    # Create table in ordered mode with failed_files_ttl_sec set
    # This should be accepted but ignored (cleanup_failed_files will be false)
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "failed_files_ttl_sec": 3,  # Will be ignored in ordered mode
            "cleanup_interval_min_ms": 2000,
            "cleanup_interval_max_ms": 2000,
            "s3queue_loading_retries": 0,
            "tracked_files_limit": 0,
        },
    )

    # Create an invalid file that will fail
    invalid_csv = b"invalid,data,here\n"
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_file.csv", invalid_csv
    )

    create_mv(node, table_name, dst_table_name)

    def get_failed_count():
        return int(node.query(
            f"SELECT count() FROM system.s3queue_metadata_cache "
            f"WHERE zookeeper_path = '{keeper_path}' AND status = 'Failed'"
        ).strip())

    def get_keeper_terminal_failed_znodes():
        return {
            name: czxid
            for name, czxid in _get_failed_znodes_czxid(node, failed_path).items()
            if not name.endswith(".retriable")
        }

    # Wait for file to fail (up to 60 seconds)
    for _ in range(60):
        if get_failed_count() > 0 and get_keeper_terminal_failed_znodes():
            break
        time.sleep(1)

    # Assert file is marked as failed, both in the in-memory cache and in Keeper
    failed_count = get_failed_count()
    assert failed_count > 0, "Invalid file should be marked as Failed"
    keeper_failed_before = get_keeper_terminal_failed_znodes()
    assert len(keeper_failed_before) > 0, "Failed file should have a /failed znode in Keeper"

    # Wait past the TTL period and confirm a cleanup run completed afterwards.
    time.sleep(4)
    sweep_marker = f"StorageObjectStorageQueue({keeper_path}): Node limits check finished"
    sweeps_before = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
    swept = False
    for _ in range(30):
        sweeps_now = sum(1 for line in node.grep_in_log("Node limits check finished").splitlines() if sweep_marker in line)
        if sweeps_now > sweeps_before:
            swept = True
            break
        time.sleep(0.5)
    assert swept, f"Cleanup run did not complete after failed_files_ttl_sec in ordered mode for {keeper_path}"

    # In ordered mode, TTL cleanup is disabled, so the failed file should still be
    # there both in the in-memory cache AND as the exact original znode in Keeper - checking
    # only the cache would still pass even if failed_files_ttl_sec incorrectly
    # deleted the real Keeper node, since the cache is not refreshed here.
    failed_count_after = get_failed_count()
    assert failed_count_after == failed_count, \
        "Failed files should NOT be cleaned up in ordered mode (cleanup_failed_files is disabled)"
    keeper_failed_after = get_keeper_terminal_failed_znodes()
    assert keeper_failed_after == keeper_failed_before, (
        f"Failed file's original znode should NOT be removed or recreated in Keeper ordered mode: "
        f"{keeper_failed_before} -> {keeper_failed_after}"
    )

    # Cleanup
    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_failed_files_ttl_does_not_reset_retry_counter(started_cluster):
    """Test that failed_files_ttl_sec cleanup does NOT reset the retry counter.

    This test verifies the fix for the bug where TTL cleanup was deleting .retriable
    nodes (which store the retry count), causing the retry counter to reset to 0
    and allowing files to retry forever instead of reaching the terminal failed state.

    The test creates a race condition where:
    1. A file fails and creates a .retriable node with retries=0
    2. TTL cleanup runs and (with the bug) would delete the .retriable node
    3. The file retries and (with the bug) would restart from retries=0

    With the fix, .retriable nodes are skipped by cleanup, so retries increment
    correctly and the file reaches terminal failed state after s3queue_loading_retries.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ttl_retry_counter_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # Set up timing to create the race condition:
    # - polling_min_timeout_ms=5000: 5 seconds between retry attempts
    # - failed_files_ttl_sec=2: TTL cleanup tries to delete nodes after 2 seconds
    # - cleanup_interval=2000ms: cleanup sweep runs every 2 seconds
    # This means cleanup runs 2-3 times between retry attempts, exercising the race.
    #
    # With the bug: .retriable node gets deleted before next retry, counter resets to 0
    # With the fix: .retriable node is preserved, retries increment to 3 → terminal failed

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 3,  # Allow 3 retries before terminal failure
            "failed_files_ttl_sec": 2,  # TTL shorter than retry interval
            "cleanup_interval_min_ms": 2000,
            "cleanup_interval_max_ms": 2000,
            "polling_min_timeout_ms": 5000,  # 5 seconds between retries
            "polling_max_timeout_ms": 5000,
        },
    )

    # Create one invalid CSV file that will fail every time
    invalid_csv = b"not,valid,data\n"
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_retry.csv", invalid_csv
    )

    create_mv(node, table_name, dst_table_name)

    def get_file_status():
        """Get the file's status from metadata cache."""
        result = node.query(
            f"SELECT status FROM system.s3queue_metadata_cache "
            f"WHERE zookeeper_path = '{keeper_path}' AND file_name = 'bad_retry.csv'"
        ).strip()
        return result if result else None

    def get_retry_count_from_keeper():
        """Parse retry count from zookeeper node data.

        Queries both terminal failed nodes and .retriable nodes.
        Returns (retries, is_terminal) tuple.
        """
        failed_path = f"{keeper_path}/failed"

        # Get all failed nodes (both terminal and .retriable)
        result = node.query(
            f"SELECT name, value FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()

        if not result:
            return None, False

        for line in result.split("\n"):
            parts = line.split("\t")
            if len(parts) != 2:
                continue

            node_name, node_value = parts

            # Parse the NodeMetadata JSON-like structure
            # Format is roughly: {"file_path":"...","retries":N,...}
            import re

            # Node names are hashes, not filenames - check file_path in the JSON instead
            file_path_match = re.search(r'"file_path"\s*:\s*"([^"]*)"', node_value)
            if not file_path_match or "bad_retry.csv" not in file_path_match.group(1):
                continue

            is_terminal = not node_name.endswith(".retriable")

            # Extract retries count - the data format is a simple struct with retries field
            match = re.search(r'"retries"\s*:\s*(\d+)', node_value)
            if match:
                retries = int(match.group(1))
                return retries, is_terminal

        return None, False

    logging.info("Waiting for file to go through retry cycles...")

    # Track retry progression to detect if counter is resetting
    max_retries_seen = -1
    timeout = 90  # 90 seconds should be enough for 4 attempts at 5s intervals + overhead

    for elapsed in range(timeout):
        time.sleep(1)

        status = get_file_status()
        retries, is_terminal = get_retry_count_from_keeper()

        if retries is not None:
            if retries > max_retries_seen:
                max_retries_seen = retries
                logging.info(
                    f"[{elapsed}s] Retry count: {retries}, "
                    f"terminal: {is_terminal}, status: {status}"
                )

            # Success case: reached terminal failed state with exactly 3 retries
            if is_terminal and retries == 3:
                logging.info(
                    f"SUCCESS: File reached terminal failed state with retries={retries} after {elapsed}s"
                )
                assert status == "Failed", \
                    f"Status should be 'Failed' in terminal state, got: {status}"
                # Capture the confirming observation. The terminal failed node is
                # itself subject to failed_files_ttl_sec (2s here), so re-reading
                # Keeper after the loop can legitimately find it already swept.
                observed_retries = retries
                observed_terminal = is_terminal
                observed_status = status
                break

            # Bug detection: retry counter went backwards (got reset)
            if retries < max_retries_seen:
                pytest.fail(
                    f"BUG DETECTED: Retry counter reset from {max_retries_seen} to {retries}. "
                    f"The .retriable node was likely deleted by TTL cleanup, breaking the retry limit invariant."
                )
        else:
            # File not in failed state yet, still processing
            if elapsed % 10 == 0:
                logging.info(f"[{elapsed}s] File not in failed state yet, status: {status}")

    else:
        # Timeout - distinguish between "stuck retrying" vs "never started"
        final_retries, final_is_terminal = get_retry_count_from_keeper()
        final_status = get_file_status()

        if final_retries is not None and not final_is_terminal:
            pytest.fail(
                f"TIMEOUT: File stuck retrying after {timeout}s. "
                f"Last retry count: {final_retries}, max seen: {max_retries_seen}. "
                f"The retry counter may be resetting (bug present), preventing terminal failure."
            )
        else:
            pytest.fail(
                f"TIMEOUT: File did not reach terminal failed state after {timeout}s. "
                f"Status: {final_status}, retries: {final_retries}, terminal: {final_is_terminal}"
            )

    # Final verification, against what was observed at the moment the file reached
    # the terminal state. Deleting terminal failed nodes after failed_files_ttl_sec
    # is the feature under test, so Keeper must not be re-read here.
    assert observed_terminal, \
        f"File should have reached terminal failed state (no .retriable suffix), status: {observed_status}"
    assert observed_retries == 3, \
        f"Terminal failed node should have retries=3, got: {observed_retries}"

    logging.info("Test passed: retry counter was NOT reset by TTL cleanup")

    # Cleanup
    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_success_clears_stale_retriable_marker(started_cluster):
    """A file that fails a few times (leaving a live `.retriable` marker with a nonzero
    retry count) and then succeeds must have that marker cleared as part of the same
    success. Left behind, it would resurface with its stale retry count if the path
    is ever reprocessed later (e.g. after /processed expires via TTL/limit), and could
    even reject a fresh claim outright if loading_retries has since been lowered.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_success_clears_retriable_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"
    file_name = "flaky_then_ok.csv"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 5,
            "polling_min_timeout_ms": 1000,
            "polling_max_timeout_ms": 1000,
        },
    )

    # Invalid content: the file will fail and accumulate a live `.retriable` marker.
    put_s3_file_content(started_cluster, f"{files_path}/{file_name}", b"not,valid,data\n")

    create_mv(node, table_name, dst_table_name)

    def retriable_retries():
        result = node.query(
            f"SELECT value FROM system.zookeeper WHERE path = '{failed_path}' "
            f"AND name LIKE '%.retriable'"
        ).strip()
        for line in result.split("\n"):
            if not line:
                continue
            match = re.search(r'"retries"\s*:\s*(\d+)', line)
            if match:
                return int(match.group(1))
        return None

    # Wait until at least one failure has happened and left a live .retriable marker.
    retries_before_fix = None
    for _ in range(60):
        retries_before_fix = retriable_retries()
        if retries_before_fix is not None and retries_before_fix >= 1:
            break
        time.sleep(1)
    assert retries_before_fix is not None and retries_before_fix >= 1, (
        f"expected a live .retriable marker with retries >= 1 before overwriting the "
        f"file, got: {retries_before_fix}"
    )

    # Overwrite with valid content: the next retry attempt will succeed.
    put_s3_file_content(started_cluster, f"{files_path}/{file_name}", b"1,2,3\n")

    processed_ready = False
    for _ in range(60):
        result = node.query(
            f"SELECT count() FROM {dst_table_name}"
        ).strip()
        if result and int(result) > 0:
            processed_ready = True
            break
        time.sleep(1)
    assert processed_ready, "file never succeeded after being fixed"

    # The .retriable marker must be gone now - cleared atomically with success.
    # Rows become visible before the later Keeper commit removes the marker, so poll for it.
    remaining = None
    for _ in range(60):
        remaining = node.query(
            f"SELECT name FROM system.zookeeper WHERE path = '{failed_path}' "
            f"AND name LIKE '%.retriable'"
        ).strip()
        if remaining == "":
            break
        time.sleep(1)
    assert remaining == "", (
        f"stale .retriable marker(s) survived a successful reprocess: {remaining}"
    )

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_ordered_mode_non_max_processed_file_clears_stale_retriable_marker(started_cluster):
    """In ordered mode, only a bucket's max-processed file (by lexicographic path,
    within a single commit batch) goes through prepareProcessedRequestsImpl, which
    clears a live `.retriable` marker. Other Processed files in the same bucket go
    through prepareResetProcessingRequests instead, which previously never cleared
    `.retriable`, leaking a stale retry-count node forever for any successful file
    that happens not to be its bucket's max path in the batch that commits it.

    Forces both files into bucket 0 via `buckets: 1`. `a_flaky.csv` fails first
    (alone, in its own batch) leaving a live `.retriable` marker, then is fixed and
    committed in the same batch as `z_valid.csv` - whose lexicographically larger
    path makes it the bucket's max-processed file, pushing `a_flaky.csv` through the
    non-max (reset) branch this fix targets.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ordered_non_max_retriable_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"
    flaky_file = "a_flaky.csv"
    valid_file = "z_valid.csv"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "buckets": 1,
            "processing_threads_num": 1,
            "s3queue_loading_retries": 5,
            "polling_min_timeout_ms": 1000,
            "polling_max_timeout_ms": 1000,
        },
    )

    # Invalid content: this file will fail alone and accumulate a live `.retriable` marker.
    put_s3_file_content(started_cluster, f"{files_path}/{flaky_file}", b"not,valid,data\n")

    create_mv(node, table_name, dst_table_name)

    def retriable_retries():
        result = node.query(
            f"SELECT value FROM system.zookeeper WHERE path = '{failed_path}' "
            f"AND name LIKE '%.retriable'"
        ).strip()
        for line in result.split("\n"):
            if not line:
                continue
            match = re.search(r'"retries"\s*:\s*(\d+)', line)
            if match:
                return int(match.group(1))
        return None

    retries_before_fix = None
    for _ in range(60):
        retries_before_fix = retriable_retries()
        if retries_before_fix is not None and retries_before_fix >= 1:
            break
        time.sleep(1)
    assert retries_before_fix is not None and retries_before_fix >= 1, (
        f"expected a live .retriable marker with retries >= 1 before overwriting the "
        f"file, got: {retries_before_fix}"
    )

    # Stop consumption and wait until any in-flight poll has finished and the single streaming task
    # has entered the stopped state ("Background consumption is stopped"), then fix the flaky file
    # and publish the valid file before starting again. That guarantees the first poll after START
    # sees both files and commits them in one batch, making z_valid.csv the bucket's max file and
    # pushing a_flaky.csv through the non-max success (reset) branch.
    node.query(f"SYSTEM STOP {table_name}")

    stopped_marker = f"StorageS3Queue (default.{table_name}): Background consumption is stopped"
    stopped = False
    for _ in range(60):
        if node.contains_in_log(stopped_marker):
            stopped = True
            break
        time.sleep(0.5)
    assert stopped, "background consumption did not become idle after SYSTEM STOP"

    reset_marker = (
        f"StorageObjectStorageQueue({keeper_path}): "
        f"Resetting processing for {files_path}/{flaky_file}"
    )
    reset_count_before_start = sum(
        1
        for line in node.grep_in_log("Resetting processing for").splitlines()
        if reset_marker in line
    )

    put_s3_file_content(started_cluster, f"{files_path}/{flaky_file}", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/{valid_file}", b"4,5,6\n")
    node.query(f"SYSTEM START {table_name}")

    processed_ready = False
    for _ in range(60):
        result = node.query(f"SELECT count() FROM {dst_table_name}").strip()
        if result and int(result) >= 2:
            processed_ready = True
            break
        time.sleep(1)
    assert processed_ready, "both files never succeeded after fixing the flaky one"

    # The .retriable marker for the non-max (flaky) file must be gone now.
    # Rows become visible before the later Keeper commit removes the marker, so poll for it.
    remaining = None
    for _ in range(60):
        remaining = node.query(
            f"SELECT name FROM system.zookeeper WHERE path = '{failed_path}' "
            f"AND name LIKE '%.retriable'"
        ).strip()
        if remaining == "":
            break
        time.sleep(1)
    assert remaining == "", (
        f"stale .retriable marker(s) survived a successful non-max-file reprocess: {remaining}"
    )

    reset_logged = False
    for _ in range(30):
        reset_count_after = sum(
            1
            for line in node.grep_in_log("Resetting processing for").splitlines()
            if reset_marker in line
        )
        if reset_count_after > reset_count_before_start:
            reset_logged = True
            break
        time.sleep(0.5)
    assert reset_logged, f"expected {reset_marker!r} after SYSTEM START"

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_ordered_mode_rejects_mismatched_tracked_files_limit(started_cluster):
    """Two ordered-mode tables attaching to the same keeper_path with different
    tracked_files_limit values must fail to both attach, since tracked_files_limit
    also gates /failed cleanup in ordered mode (not just unordered), so replicas
    must agree on it - otherwise failed-node eviction timing would depend on which
    replica wins the cleanup lock race rather than on shared Keeper metadata.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ordered_limit_mismatch_{uuid.uuid4().hex[:8]}"
    other_table_name = f"{table_name}_other"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": 100,
        },
    )

    error = create_table(
        started_cluster,
        node,
        other_table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": 200,
        },
        expect_error=True,
    )
    assert "tracked_files_limit" in error, \
        f"Expected metadata mismatch error mentioning tracked_files_limit, got: {error}"

    node.query(f"DROP TABLE {table_name}")


def test_ordered_mode_rejects_mismatched_tracked_file_ttl_sec(started_cluster):
    """Ordered-mode tables sharing a keeper_path must agree on tracked_file_ttl_sec, because it is what
    expires `/failed` in ordered mode: otherwise a replica with a TTL would delete failure records
    that a replica without one keeps indefinitely."""
    node = started_cluster.instances["instance"]

    table_name = f"test_ordered_ttl_mismatch_{uuid.uuid4().hex[:8]}"
    other_table_name = f"{table_name}_other"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": 0,
            "tracked_file_ttl_sec": 0,
        },
    )

    error = create_table(
        started_cluster,
        node,
        other_table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_files_limit": 0,
            "tracked_file_ttl_sec": 60,
        },
        expect_error=True,
    )
    assert "tracked_files_ttl_sec" in error, \
        f"Expected metadata mismatch error mentioning tracked_files_ttl_sec, got: {error}"

    node.query(f"DROP TABLE {table_name}")


def test_lowering_loading_retries_is_honored_same_process_hot_cache(started_cluster):
    """Test that lowering `s3queue_loading_retries` mid-retry is honored immediately
    in the SAME process, without a restart - i.e. when the in-memory FileStatus cache
    is already hot (state=Failed) rather than cold (state=None).

    Regression for: trySetProcessing()/prepareSetProcessingRequests()'s `state ==
    Failed` branch revalidated against Keeper's live retry count and correctly denied
    a new processing attempt once `keeper_retries >= max_loading_retries`, but never
    called tryTerminalizeExhaustedRetriableMarker() before returning. So an exhausted
    `.retriable` marker observed via this hot-cache path stayed a `.retriable` node
    forever: not retryable, and invisible to both `failed_files_ttl_sec` and `SYSTEM
    DROP S3QUEUE FAILED FILES` (which intentionally skip `.retriable` nodes). This is
    the same underlying gap as the cold-cache/after-restart case covered by
    test_lowering_loading_retries_is_honored_after_restart, but reached via a
    different code path (state == Failed hot-cache branch vs. state == None fresh-file
    branch), which is why a restart is deliberately NOT performed here.

    Steps:
    1. A file fails repeatedly with `s3queue_loading_retries` set high, so it does not
       reach terminal state on its own; wait until Keeper's `.retriable` marker shows
       retries == 2. By this point the in-memory FileStatus cache for this file is
       already state=Failed (set locally after each retriable failure).
    2. Lower `s3queue_loading_retries` to 2 via ALTER TABLE ... MODIFY SETTING, while
       the live `.retriable` marker (retries=2) is still present in Keeper, and while
       the in-memory cache remains hot (no restart).
    3. Confirm the file does not get granted another processing attempt, and that the
       `.retriable` marker eventually becomes a terminal `/failed/<hash>` node.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_lower_retries_hot_cache_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 100,
            "failed_files_ttl_sec": 0,
            "polling_min_timeout_ms": 15000,
            "polling_max_timeout_ms": 15000,
        },
    )

    invalid_csv = b"not,valid,data\n"
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_lower_retries_hot.csv", invalid_csv
    )

    create_mv(node, table_name, dst_table_name)

    def get_retry_count_from_keeper():
        failed_path = f"{keeper_path}/failed"
        result = node.query(
            f"SELECT name, value FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()

        if not result:
            return None, False

        import re

        for line in result.split("\n"):
            parts = line.split("\t")
            if len(parts) != 2:
                continue
            node_name, node_value = parts
            file_path_match = re.search(r'"file_path"\s*:\s*"([^"]*)"', node_value)
            if not file_path_match or "bad_lower_retries_hot.csv" not in file_path_match.group(1):
                continue
            is_terminal = not node_name.endswith(".retriable")
            match = re.search(r'"retries"\s*:\s*(\d+)', node_value)
            if match:
                return int(match.group(1)), is_terminal
        return None, False

    logging.info("Waiting for the live .retriable marker to reach retries == 2...")
    timeout = 60
    for elapsed in range(timeout):
        time.sleep(1)
        retries, is_terminal = get_retry_count_from_keeper()
        if retries is not None:
            logging.info(f"[{elapsed}s] Retry count: {retries}, terminal: {is_terminal}")
            if not is_terminal and retries >= 2:
                break
    else:
        pytest.fail(
            f"TIMEOUT: .retriable marker did not reach retries >= 2 within {timeout}s "
            f"(last observed: {get_retry_count_from_keeper()})"
        )

    retries_before_lowering, terminal_before_lowering = get_retry_count_from_keeper()
    assert not terminal_before_lowering, (
        "Precondition failed: file already reached terminal state before the "
        "setting was lowered - the test did not exercise the intended race."
    )
    logging.info(
        f"Live .retriable marker observed with retries={retries_before_lowering}. "
        f"Lowering s3queue_loading_retries to 2 WITHOUT restarting (hot-cache path)..."
    )

    # Deliberately no restart here: the in-memory FileStatus cache for this file
    # should already be state=Failed at this point (set locally after each retriable
    # failure), so the next scheduling pass exercises the hot-cache `state == Failed`
    # branch of trySetProcessing()/prepareSetProcessingRequests(), not the cold-cache
    # `state == None` branch that the after-restart test covers.
    node.query(f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries=2")

    logging.info("Waiting to confirm no extra processing attempt is granted, and the "
                 "marker eventually becomes terminal, without a restart...")
    max_retries_seen = retries_before_lowering
    final_retries, final_is_terminal = get_retry_count_from_keeper()
    for elapsed in range(60):
        time.sleep(1)
        retries, is_terminal = get_retry_count_from_keeper()
        if retries is not None:
            if retries > max_retries_seen:
                max_retries_seen = retries
            final_retries, final_is_terminal = retries, is_terminal
            if is_terminal:
                break

    logging.info(
        f"Final: retries={final_retries}, terminal={final_is_terminal}, "
        f"max_retries_seen={max_retries_seen}"
    )

    assert max_retries_seen <= 2, (
        f"BUG: file was granted an extra processing attempt in the same process - "
        f"retry count increased from {retries_before_lowering} to {max_retries_seen} "
        f"even though s3queue_loading_retries was lowered to 2. This means the hot "
        f"in-memory cache (state=Failed) was not revalidated against Keeper's live "
        f"retry count."
    )

    assert final_is_terminal, (
        f"BUG: the exhausted .retriable marker (retries={final_retries}) was never "
        f"terminalized into a terminal /failed/<hash> node via the hot-cache "
        f"(state == Failed) path. The file is blocked from further processing but "
        f"remains invisible to both failed_files_ttl_sec and SYSTEM DROP S3QUEUE "
        f"FAILED FILES, which intentionally skip .retriable nodes."
    )


def test_lowering_loading_retries_is_honored_after_restart(started_cluster):
    """Test that lowering `s3queue_loading_retries` mid-retry is honored immediately
    after a restart, even though the in-memory retry cache is cold.

    Regression for: getPathState() only probed the terminal failed node, so a file
    whose in-memory FileStatus was fresh (state=None, e.g. right after a restart or
    on a different replica) skipped Keeper revalidation entirely in
    trySetProcessing()/prepareSetProcessingRequests(). If Keeper already held a live
    `.retriable` marker whose stored retry count met or exceeded a *newly lowered*
    `s3queue_loading_retries`, the file would still be granted one extra processing
    attempt instead of being immediately treated as exhausted.

    Steps:
    1. A file fails repeatedly with `s3queue_loading_retries` set high, so it does not
       reach the terminal state on its own; wait until Keeper's `.retriable` marker
       shows retries == 2.
    2. Lower `s3queue_loading_retries` to 2 via ALTER TABLE ... MODIFY SETTING, while
       the live `.retriable` marker (retries=2) is still present in Keeper.
    3. Restart the ClickHouse instance - this wipes the in-memory FileStatus cache,
       reproducing the cold-cache/cross-replica scenario.
    4. After the restart, the file must not be granted another processing attempt:
       the retry count must not exceed 2, and the file must end up in the terminal
       Failed state without incrementing past the newly lowered limit.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_lower_retries_restart_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            # High enough that the file does not reach terminal failure on its own
            # before we lower the limit below.
            "s3queue_loading_retries": 100,
            "failed_files_ttl_sec": 0,  # Disabled: avoid a TTL sweep racing with this test.
            "polling_min_timeout_ms": 15000,
            "polling_max_timeout_ms": 15000,
        },
    )

    invalid_csv = b"not,valid,data\n"
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_lower_retries.csv", invalid_csv
    )

    create_mv(node, table_name, dst_table_name)

    def get_retry_count_from_keeper():
        """Parse the retriable node's stored retry count from Keeper, if present."""
        failed_path = f"{keeper_path}/failed"
        result = node.query(
            f"SELECT name, value FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()

        if not result:
            return None, False

        import re

        for line in result.split("\n"):
            parts = line.split("\t")
            if len(parts) != 2:
                continue
            node_name, node_value = parts
            file_path_match = re.search(r'"file_path"\s*:\s*"([^"]*)"', node_value)
            if not file_path_match or "bad_lower_retries.csv" not in file_path_match.group(1):
                continue
            is_terminal = not node_name.endswith(".retriable")
            match = re.search(r'"retries"\s*:\s*(\d+)', node_value)
            if match:
                return int(match.group(1)), is_terminal
        return None, False

    logging.info("Waiting for the live .retriable marker to reach retries == 2...")
    timeout = 60
    for elapsed in range(timeout):
        time.sleep(1)
        retries, is_terminal = get_retry_count_from_keeper()
        if retries is not None:
            logging.info(f"[{elapsed}s] Retry count: {retries}, terminal: {is_terminal}")
            if not is_terminal and retries >= 2:
                break
    else:
        pytest.fail(
            f"TIMEOUT: .retriable marker did not reach retries >= 2 within {timeout}s "
            f"(last observed: {get_retry_count_from_keeper()})"
        )

    # Stop background consumption before snapshotting retries and lowering the setting so no
    # in-flight retry advances past the lowered threshold or terminalizes before restart.
    node.query(f"SYSTEM STOP {table_name}")
    stopped_marker = f"StorageS3Queue (default.{table_name}): Background consumption is stopped"
    stopped = False
    for _ in range(60):
        if node.contains_in_log(stopped_marker):
            stopped = True
            break
        time.sleep(0.5)
    assert stopped, f"{table_name} did not become idle after SYSTEM STOP"

    retries_before_lowering, terminal_before_lowering = get_retry_count_from_keeper()
    assert retries_before_lowering is not None and not terminal_before_lowering, (
        "Precondition failed: file already reached terminal state before the "
        "setting was lowered - the test did not exercise the intended race."
    )
    logging.info(
        f"Live .retriable marker observed with retries={retries_before_lowering}. "
        f"Lowering s3queue_loading_retries to {retries_before_lowering} and restarting..."
    )

    node.query(
        f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries={retries_before_lowering}"
    )

    # Restart wipes the in-memory FileStatus cache for every file, reproducing the
    # cold-cache scenario: on the next scheduling pass, the file's FileStatus starts
    # as state=None with retries=0, so the fix must revalidate against Keeper's live
    # retry count rather than trusting (or ignoring) the reset-to-zero local cache.
    node.restart_clickhouse()

    # Give the scheduler a few polling cycles to re-evaluate the file after restart.
    logging.info("Waiting after restart to confirm no extra processing attempt is granted...")
    max_retries_seen_after_restart = retries_before_lowering
    for elapsed in range(30):
        time.sleep(1)
        retries, is_terminal = get_retry_count_from_keeper()
        if retries is not None:
            if retries > max_retries_seen_after_restart:
                max_retries_seen_after_restart = retries
            if is_terminal:
                break

    final_retries, final_is_terminal = get_retry_count_from_keeper()
    logging.info(
        f"After restart: retries={final_retries}, terminal={final_is_terminal}, "
        f"max_retries_seen_after_restart={max_retries_seen_after_restart}"
    )

    assert max_retries_seen_after_restart <= retries_before_lowering, (
        f"BUG: file was granted an extra processing attempt after restart - retry "
        f"count increased from {retries_before_lowering} to {max_retries_seen_after_restart} "
        f"even though s3queue_loading_retries was lowered to {retries_before_lowering} before the restart. "
        f"This means the cold in-memory cache (state=None after restart) was not "
        f"revalidated against Keeper's live retry count."
    )

    # Regression for a second bug in the same scenario: blocking the file from a new
    # attempt (above) is not enough on its own. Only a *new* failed attempt can convert
    # a `.retriable` marker into a terminal `/failed/<hash>` node, and this marker was
    # never allowed a new attempt - so without an explicit terminalization path, the file
    # stayed in `.retriable` forever: not retryable (blocked by the assertion above) and
    # not cleanable, since both `failed_files_ttl_sec` and `SYSTEM DROP S3QUEUE FAILED
    # FILES` intentionally skip `.retriable` nodes. Wait past the fix's poll window and
    # confirm the file actually reaches the terminal state instead of staying stuck.
    if not final_is_terminal:
        for elapsed in range(30):
            time.sleep(1)
            final_retries, final_is_terminal = get_retry_count_from_keeper()
            if final_is_terminal:
                break

    assert final_is_terminal, (
        f"BUG: the exhausted .retriable marker (retries={final_retries}) was never "
        f"terminalized into a /failed/<hash> node after the limit was lowered below its "
        f"retry count. The file is permanently stuck: blocked from further processing "
        f"attempts, but invisible to failed_files_ttl_sec and SYSTEM DROP S3QUEUE FAILED "
        f"FILES, which both skip .retriable nodes."
    )

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_legacy_metadata_inherits_failed_files_ttl_from_tracked_ttl(started_cluster):
    """A table whose Keeper metadata predates `failed_files_ttl_sec` keeps its old cleanup behaviour.

    Before this setting existed, `/failed` was trimmed by `tracked_file_ttl_sec`. Metadata written
    then has no `failed_files_ttl_sec` key at all, so the parser falls back to `tracked_files_ttl_sec`
    for it - that fallback is the PR's backward-compatibility promise, and it has to survive a
    restart or re-attach without the user setting anything.

    Checked two ways. First, the `adjustFromKeeper` log line: proof of the parsed value specifically,
    since it is emitted only when Keeper's value differs from the local one and the local one was
    never set - exactly the legacy case - and it carries the inherited value. Second, a real failed
    file is put through the table after the re-attach and left past the inherited TTL: with
    `tracked_files_limit` pinned to 0, the count-based tracked-files sweep (which independently trims
    `/failed` using `tracked_files_ttl_sec` in non-exclusive mode - see
    `test_tracked_file_ttl_sec_does_not_expire_failed_files`) cannot also account for the removal, so
    the terminal znode disappearing is attributable only to `failed_files_ttl_sec` cleanup running
    with the inherited value, which only happens if the fallback actually took effect.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_legacy_ttl_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"
    tracked_ttl = 3
    cleanup_interval_ms = 2000

    # `failed_files_ttl_sec` is deliberately not set: this table looks like one created before the
    # setting existed, which is what makes the local value "never explicitly set".
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "tracked_file_ttl_sec": tracked_ttl,
            # Isolates the terminal-znode-expiry check below from the count-based tracked-files
            # sweep, which trims `/failed` on its own schedule and would otherwise confound it.
            "tracked_files_limit": 0,
            "cleanup_interval_min_ms": cleanup_interval_ms,
            "cleanup_interval_max_ms": cleanup_interval_ms,
            "s3queue_loading_retries": 0,
        },
    )

    zk = started_cluster.get_kazoo_client("zoo1")
    metadata_path = f"{keeper_path}/metadata"

    # Rewrite the metadata node as a pre-upgrade server would have written it: with the key absent
    # entirely, not merely set to zero. Absence is what triggers the fallback.
    raw, _ = zk.get(metadata_path)
    metadata = json.loads(raw.decode())
    assert "failed_files_ttl_sec" in metadata, (
        f"expected the current server to write the key, so its removal is meaningful: {metadata}"
    )
    assert int(metadata["tracked_files_ttl_sec"]) == tracked_ttl, metadata
    del metadata["failed_files_ttl_sec"]
    zk.set(metadata_path, json.dumps(metadata).encode())

    # Re-attach so the metadata is parsed again from Keeper.
    node.query(f"DETACH TABLE {table_name}")
    node.query(f"ATTACH TABLE {table_name}")

    # The inherited value, reported by `adjustFromKeeper`: Keeper says `tracked_ttl`, the local
    # setting was never set, so the table adopts Keeper's. Had the fallback not applied, Keeper would
    # have parsed as 0, matched the local 0, and this line would never be emitted.
    #
    # The grep pattern deliberately omits the backticks the message puts around the setting name.
    # `contains_in_log` and `grep_in_log` interpolate the pattern into a double-quoted string that is
    # then run by `bash -c`, where a backtick opens a command substitution: the setting name would be
    # executed as a command and replaced by nothing, leaving a pattern that can never match. So grep
    # for the backtick-free part and match the whole line in Python, where backticks are just text.
    expected = f"Using `failed_files_ttl_sec` from keeper: {tracked_ttl} (local: 0)"
    reported = [
        line
        for line in node.grep_in_log("from keeper: ").splitlines()
        if "failed_files_ttl_sec" in line
    ]
    assert any(expected in line for line in reported), (
        f"expected the legacy fallback to be reported in the log: {expected!r}\n"
        "`from keeper` lines for this setting instead:\n" + "\n".join(reported[-10:])
    )

    # Now confirm the inherited value actually drives cleanup, not just the log line.
    put_s3_file_content(
        started_cluster, f"{files_path}/bad_file.csv", b"invalid,data,here\n"
    )
    create_mv(node, table_name, dst_table_name)

    def terminal_failed_znodes():
        result = node.query(
            f"SELECT name FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()
        names = result.split("\n") if result else []
        return {name for name in names if not name.endswith(".retriable")}

    terminal_ready = False
    for _ in range(60):
        if terminal_failed_znodes():
            terminal_ready = True
            break
        time.sleep(1)
    assert terminal_ready, "expected the invalid file to reach terminal failure"

    # Past the inherited TTL, with several cleanup sweeps to run.
    time.sleep(tracked_ttl + 4 * cleanup_interval_ms / 1000)

    assert terminal_failed_znodes() == set(), (
        "the terminal failed znode survived past the inherited failed_files_ttl_sec - "
        "the legacy fallback value is not actually driving cleanup"
    )

    node.query(f"DROP TABLE {table_name}")
    node.query(f"DROP TABLE {dst_table_name}")


def test_wait_for_path_reads_loading_retries_live(started_cluster):
    """`waitForPathToBeProcessed()` must react to `ALTER TABLE ... MODIFY SETTING s3queue_loading_retries`
    made while a `SYSTEM FLUSH OBJECT STORAGE QUEUE ... PATH` wait is already in progress, not to a
    retry-limit value captured when the wait started - AND it must distinguish an already-terminal
    `/failed/<hash>` node from a live `.retriable` marker while doing so.

    The file is failed with `s3queue_loading_retries=0`, so `prepareFailedRequestsImpl` creates a
    terminal `/failed/<hash>` node directly (no `.retriable` marker at all - see the `retriable =
    max_loading_retries != 0` condition), and the background streaming loop never touches it again -
    no ongoing retry race to control for.

    The pause failpoint then parks the wait right before its terminality check. While parked, the
    limit is *raised* to 5. A terminal `/failed/<hash>` node is permanent and must never be treated
    as retryable again, no matter how high `s3queue_loading_retries` is later raised - so the wait
    must still raise ABORTED immediately once unparked, exactly as it would have before the ALTER.
    If the terminality check incorrectly re-applied the live retry-limit comparison to this terminal
    node (instead of only to a live `.retriable` marker), it would wrongly keep waiting past query
    timeout instead of raising ABORTED right away.
    """
    node = started_cluster.instances["instance"]
    table_name = f"test_wait_live_retries_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"
    file_name = "bad_one.csv"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 0,
            "failed_files_ttl_sec": 0,
            "tracked_files_limit": 0,
        },
    )

    put_s3_file_content(started_cluster, f"{files_path}/{file_name}", b"invalid,data,here\n")

    create_mv(node, table_name, dst_table_name)

    def failed_znode_count():
        result = node.query(
            f"SELECT count() FROM system.zookeeper WHERE path = '{failed_path}'"
        ).strip()
        return int(result) if result else 0

    failed_ready = False
    for _ in range(60):
        if failed_znode_count() == 1:
            failed_ready = True
            break
        time.sleep(1)
    assert failed_ready, (
        "expected the file to reach a terminal Failed state (loading_retries=0 means "
        "terminal on the first failure, with no .retriable marker created at all)"
    )

    # Sanity: confirm this is genuinely the terminal-node path, not a live .retriable marker -
    # otherwise this test would silently stop exercising the terminal case it's meant to cover.
    retriable_count = node.query(
        f"SELECT count() FROM system.zookeeper WHERE path = '{failed_path}' "
        f"AND name LIKE '%.retriable'"
    ).strip()
    assert retriable_count == "0", (
        "expected no live .retriable marker with loading_retries=0 - the file should have "
        "gone straight to a terminal /failed/<hash> node"
    )

    failpoint = "object_storage_queue_pause_before_wait_retry_check"
    query_timeout_sec = 15
    flush_errors = []
    flush_thread = None

    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)

        def run_flush():
            try:
                node.query(
                    f"SYSTEM FLUSH OBJECT STORAGE QUEUE default.{table_name} "
                    f"PATH '{files_path}/{file_name}'",
                    timeout=60,
                )
            except Exception as exc:
                flush_errors.append(exc)

        flush_thread = threading.Thread(target=run_flush, daemon=True)
        flush_thread.start()

        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)

        # Raise the limit while parked - well past the file's zero recorded retries. This must NOT
        # resurrect the terminal node as retryable.
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries=5",
            timeout=query_timeout_sec,
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)

        flush_thread.join(timeout=30)
        assert not flush_thread.is_alive(), (
            "SYSTEM FLUSH did not return after the terminality check was unparked - a terminal "
            "/failed/<hash> node must raise ABORTED immediately regardless of a later-raised "
            "s3queue_loading_retries, not keep waiting"
        )
        assert len(flush_errors) == 1, f"expected exactly one error, got: {flush_errors}"
        assert "failed to be processed" in str(flush_errors[0]), (
            f"expected an ABORTED 'failed to be processed' error for the terminal node, "
            f"got: {flush_errors[0]}"
        )
    finally:
        try:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        except Exception:
            pass

        if flush_thread is not None and flush_thread.is_alive():
            try:
                node.query(
                    f"KILL QUERY WHERE query LIKE '%FLUSH OBJECT STORAGE QUEUE%{table_name}%' SYNC",
                    timeout=query_timeout_sec,
                )
            except Exception:
                pass
            flush_thread.join(timeout=10)

        for drop_sql in (
            f"DROP VIEW IF EXISTS {table_name}_mv",
            f"DROP TABLE IF EXISTS {table_name}",
            f"DROP TABLE IF EXISTS {dst_table_name}",
        ):
            try:
                node.query(drop_sql, timeout=query_timeout_sec)
            except Exception:
                pass


def test_reconcile_failed_cache_with_zero_multiread_batch_size(started_cluster):
    """`keeper_multiread_batch_size = 0` disables Keeper MultiRead batching and must not hang
    failed-files cache reconciliation.

    Regression for `ObjectStorageQueueMetadata::reconcileFailedFilesCache()` looping with
    `i += batch_size` where `batch_size == 0`, which spun forever while holding the Keeper
    `cleanup_lock` and caused `DETACH TABLE` / `DROP TABLE` to hang indefinitely.
    """
    node = started_cluster.instances["instance2"]
    config_path = "/etc/clickhouse-server/config.d/keeper_multiread_batch_size.xml"
    backup_path = f"/tmp/keeper_multiread_batch_size_{uuid.uuid4().hex[:8]}.xml"
    config_backed_up = False
    test_failed = False
    zk = None

    table_name = f"test_zero_multiread_batch_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    keep_path = f"{files_path}/bad_keep.csv"
    evict_path = f"{files_path}/bad_evict.csv"
    failed_path = f"{keeper_path}/failed"
    cleanup_interval_ms = 1000
    query_timeout_sec = 15

    def drop_test_tables():
        failed = False
        for drop_sql in (
            f"DROP TABLE IF EXISTS {table_name}_mv",
            f"DROP TABLE IF EXISTS {table_name}",
            f"DROP TABLE IF EXISTS {dst_table_name}",
        ):
            try:
                node.query(drop_sql, timeout=query_timeout_sec)
            except Exception:
                failed = True
        return failed

    try:
        # Preserve any pre-existing config file (and remove our temporary override if none existed).
        node.exec_in_container(
            [
                "bash",
                "-c",
                f"test ! -f {config_path} || mv --no-clobber {config_path} {backup_path}",
            ]
        )
        config_backed_up = True

        node.replace_config(
            config_path,
            "<clickhouse><keeper_multiread_batch_size>0</keeper_multiread_batch_size></clickhouse>",
        )
        node.restart_clickhouse()
        assert (
            node.query(
                "SELECT getServerSetting('keeper_multiread_batch_size')",
                timeout=query_timeout_sec,
            ).strip()
            == "0"
        )

        create_table(
            started_cluster,
            node,
            table_name,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "failed_files_ttl_sec": 3600,
                "tracked_files_limit": 0,
                "cleanup_interval_min_ms": cleanup_interval_ms,
                "cleanup_interval_max_ms": cleanup_interval_ms,
                "s3queue_loading_retries": 0,
            },
        )

        put_s3_file_content(started_cluster, keep_path, b"invalid,data,here\n")
        put_s3_file_content(started_cluster, evict_path, b"invalid,data,here\n")

        create_mv(node, table_name, dst_table_name)

        def get_cache_statuses():
            result = node.query(
                f"SELECT file_path, status FROM system.s3queue_metadata_cache "
                f"WHERE zookeeper_path = '{keeper_path}'",
                timeout=query_timeout_sec,
            ).strip()
            statuses = {}
            for line in result.splitlines():
                if not line:
                    continue
                file_path, status = line.split("\t", 1)
                statuses[file_path] = status
            return statuses

        both_failed = False
        for _ in range(60):
            statuses = get_cache_statuses()
            if statuses.get(keep_path) == "Failed" and statuses.get(evict_path) == "Failed":
                both_failed = True
                break
            time.sleep(1)
        assert both_failed, (
            f"Expected both files to fail, got {get_cache_statuses()}"
        )

        # Read raw Keeper znodes directly via Kazoo (avoiding SQL TabSeparated escaping)
        # and confirm both terminal znodes exist before deleting only evict_path's znode.
        # Keeping keep_path's znode ensures /failed stays non-empty so reconciliation
        # reaches the keeper_multiread_batch_size loop rather than returning early.
        zk = started_cluster.get_kazoo_client("zoo1")
        terminal_znodes = {}
        for _ in range(30):
            terminal_znodes.clear()
            for zname in zk.get_children(failed_path):
                if zname.endswith(".retriable"):
                    continue
                raw, stat = zk.get(f"{failed_path}/{zname}")
                node_file_path = json.loads(raw.decode()).get("file_path", "")
                if node_file_path in (keep_path, evict_path):
                    terminal_znodes[node_file_path] = (zname, stat.czxid)
            if len(terminal_znodes) == 2:
                break
            time.sleep(1)
        assert len(terminal_znodes) == 2, (
            f"Expected terminal znodes for both files in Keeper, got {terminal_znodes}"
        )
        keep_znode, keep_czxid = terminal_znodes[keep_path]
        evict_znode, _ = terminal_znodes[evict_path]
        assert keep_znode != evict_znode

        # Remove the S3 object first so evict_path is not re-processed after cache eviction,
        # then delete only its Keeper /failed znode to simulate external cleanup on another replica.
        started_cluster.minio_client.remove_object(
            started_cluster.minio_bucket, evict_path
        )
        zk.delete(f"{failed_path}/{evict_znode}")

        evicted = False
        for _ in range(30):
            statuses = get_cache_statuses()
            if evict_path not in statuses and statuses.get(keep_path) == "Failed":
                evicted = True
                break
            time.sleep(1)

        assert evicted, (
            f"reconcileFailedFilesCache() did not evict {evict_path} with "
            f"keeper_multiread_batch_size=0; cache={get_cache_statuses()}"
        )

        remaining_znodes = set(zk.get_children(failed_path))
        keep_stat = zk.exists(f"{failed_path}/{keep_znode}")
        assert (
            keep_stat is not None
            and keep_stat.czxid == keep_czxid
            and evict_znode not in remaining_znodes
        ), (
            f"Expected original {keep_znode} (czxid={keep_czxid}, after={keep_stat}) kept and "
            f"{evict_znode} deleted in Keeper, got {remaining_znodes}"
        )

        # Verify table detach/attach does not hang due to cleanup_task holding cleanup_lock.
        node.query(f"DETACH TABLE {table_name}", timeout=query_timeout_sec)
        node.query(f"ATTACH TABLE {table_name}", timeout=query_timeout_sec)
    except BaseException:
        test_failed = True
        raise
    finally:
        drop_failed = drop_test_tables()

        if zk is not None:
            try:
                zk.stop()
                zk.close()
            except Exception:
                pass

        if config_backed_up:
            restore_error = None
            try:
                node.exec_in_container(
                    [
                        "bash",
                        "-c",
                        f"if [ -f {backup_path} ]; then mv {backup_path} {config_path}; else rm -f {config_path}; fi",
                    ]
                )
            except Exception as exc:
                restore_error = exc
                logging.error("Failed to restore %s: %s", config_path, exc)

            try:
                node.stop_clickhouse(stop_wait_sec=10)
            except Exception:
                node.stop_clickhouse(kill=True)
            node.start_clickhouse()

            if drop_failed:
                drop_test_tables()

            if restore_error is not None and not test_failed:
                raise restore_error


def test_flush_waits_for_active_retry_when_loading_retries_lowered(started_cluster):
    """`SYSTEM FLUSH OBJECT STORAGE QUEUE` must not prematurely raise `ABORTED` when
    `s3queue_loading_retries` is lowered while a retry attempt already owns the file's
    `/processing/<hash>` claim, and must still raise `ABORTED` promptly without mutating
    Keeper when an exhausted `.retriable` marker has no active claim.
    """
    node = started_cluster.instances["instance"]
    failpoint = "object_storage_queue_pause_before_pull"

    table_name = f"test_flush_active_retry_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    failed_path = f"{keeper_path}/failed"
    processing_path = f"{keeper_path}/processing"
    processed_path = f"{keeper_path}/processed"
    repaired_file_path = f"{files_path}/retry_then_fix.csv"
    exhausted_file_path = f"{files_path}/still_bad.csv"
    query_timeout_sec = 15

    zk = None
    flush_thread = None
    flush_done = threading.Event()
    flush_errors = []
    flush_query_id = f"flush_{table_name}_{uuid.uuid4().hex[:8]}"

    def find_retriable_znode(target_file_path, timeout_s=60):
        for _ in range(timeout_s):
            if zk.exists(failed_path):
                for zname in zk.get_children(failed_path):
                    if not zname.endswith(".retriable"):
                        continue
                    raw, _ = zk.get(f"{failed_path}/{zname}")
                    if json.loads(raw.decode()).get("file_path") == target_file_path:
                        return zname
            time.sleep(1)
        return None

    def count_stopped_lines():
        stopped_marker = (
            f"StorageS3Queue (default.{table_name}): Background consumption is stopped"
        )
        return sum(
            1
            for line in node.grep_in_log("Background consumption is stopped").splitlines()
            if stopped_marker in line
        )

    def wait_for_stopped_count_increase(before_count, timeout_s=30):
        for _ in range(timeout_s * 2):
            after_count = count_stopped_lines()
            if after_count > before_count:
                return after_count
            time.sleep(0.5)
        raise AssertionError(f"{table_name} did not become idle after SYSTEM STOP")

    try:
        create_table(
            started_cluster,
            node,
            table_name,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "s3queue_loading_retries": 5,
                "failed_files_ttl_sec": 0,
                "tracked_files_limit": 0,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
                "processing_threads_num": 1,
            },
        )

        # Phase 1: Establish a live .retriable marker for repaired_file_path.
        put_s3_file_content(started_cluster, repaired_file_path, b"invalid,data,here\n")
        create_mv(node, table_name, dst_table_name)

        zk = started_cluster.get_kazoo_client("zoo1")
        retriable_znode = find_retriable_znode(repaired_file_path)
        assert retriable_znode is not None, (
            f"Expected .retriable marker for {repaired_file_path} in Keeper"
        )
        node_hash = retriable_znode.removesuffix(".retriable")
        assert zk.exists(f"{failed_path}/{node_hash}") is None

        stopped_before = count_stopped_lines()
        node.query(f"SYSTEM STOP {table_name}", timeout=query_timeout_sec)
        stopped_before = wait_for_stopped_count_increase(stopped_before)

        put_s3_file_content(started_cluster, repaired_file_path, b"1,2,3\n")
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        node.query(f"SYSTEM START {table_name}", timeout=query_timeout_sec)

        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)

        assert zk.exists(f"{processing_path}/{node_hash}") is not None, (
            "Expected active processing claim in Keeper while worker is paused"
        )
        assert zk.exists(f"{failed_path}/{retriable_znode}") is not None
        assert zk.exists(f"{failed_path}/{node_hash}") is None
        assert zk.exists(f"{processed_path}/{node_hash}") is None

        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries = 0",
            timeout=query_timeout_sec,
        )

        def run_flush():
            try:
                node.query(
                    f"SYSTEM FLUSH OBJECT STORAGE QUEUE default.{table_name} "
                    f"PATH '{repaired_file_path}'",
                    query_id=flush_query_id,
                    timeout=60,
                )
            except Exception as exc:
                flush_errors.append(exc)
            finally:
                flush_done.set()

        flush_thread = threading.Thread(target=run_flush, daemon=True)
        flush_thread.start()

        flush_running = False
        for _ in range(150):
            if flush_done.is_set():
                break
            in_processes = int(
                node.query(
                    f"SELECT count() FROM system.processes "
                    f"WHERE query_id = '{flush_query_id}'",
                    timeout=query_timeout_sec,
                ).strip()
            )
            if in_processes > 0:
                flush_running = True
                break
            time.sleep(0.1)

        assert not flush_errors, (
            f"SYSTEM FLUSH prematurely aborted while active attempt held processing claim: "
            f"{flush_errors[0]}"
        )
        assert flush_running, "SYSTEM FLUSH did not enter system.processes as expected"

        assert not flush_done.wait(timeout=2.5), (
            f"SYSTEM FLUSH returned early while active attempt was still paused; errors={flush_errors}"
        )
        assert zk.exists(f"{failed_path}/{retriable_znode}") is not None
        assert zk.exists(f"{failed_path}/{node_hash}") is None

        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        assert flush_done.wait(timeout=60), (
            "SYSTEM FLUSH did not complete within 60s after releasing the active attempt"
        )
        flush_thread.join(timeout=10)
        assert not flush_thread.is_alive()
        assert not flush_errors, f"Unexpected FLUSH error after releasing attempt: {flush_errors}"

        assert (
            int(node.query(f"SELECT count() FROM {dst_table_name}", timeout=query_timeout_sec).strip())
            == 1
        )
        assert zk.exists(f"{processed_path}/{node_hash}") is not None
        assert zk.exists(f"{processing_path}/{node_hash}") is None
        assert zk.exists(f"{failed_path}/{node_hash}") is None
        assert zk.exists(f"{failed_path}/{retriable_znode}") is None

        # Phase 2: A genuinely exhausted .retriable marker with NO active processing claim must
        # still cause FLUSH to fail immediately with ABORTED without mutating Keeper state.
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries = 5",
            timeout=query_timeout_sec,
        )
        put_s3_file_content(started_cluster, exhausted_file_path, b"invalid,data,here\n")

        exhausted_retriable = find_retriable_znode(exhausted_file_path)
        assert exhausted_retriable is not None, (
            f"Expected .retriable marker for {exhausted_file_path} in Keeper"
        )
        exhausted_hash = exhausted_retriable.removesuffix(".retriable")

        node.query(f"SYSTEM STOP {table_name}", timeout=query_timeout_sec)
        wait_for_stopped_count_increase(stopped_before)
        assert zk.exists(f"{processing_path}/{exhausted_hash}") is None, (
            "Expected no active processing claim after SYSTEM STOP became idle"
        )

        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_loading_retries = 0",
            timeout=query_timeout_sec,
        )
        flush_err = node.query_and_get_error(
            f"SYSTEM FLUSH OBJECT STORAGE QUEUE default.{table_name} PATH '{exhausted_file_path}'",
            timeout=query_timeout_sec,
        )
        assert flush_err, "Expected FLUSH to abort for exhausted marker with no active claim"
        assert "ABORTED" in flush_err or "failed to be processed" in flush_err.lower(), (
            f"Unexpected FLUSH error for exhausted marker: {flush_err}"
        )
        assert zk.exists(f"{failed_path}/{exhausted_retriable}") is not None
        assert zk.exists(f"{failed_path}/{exhausted_hash}") is None
    finally:
        try:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        except Exception:
            pass

        if flush_thread is not None and flush_thread.is_alive():
            try:
                node.query(
                    f"KILL QUERY WHERE query_id = '{flush_query_id}' SYNC",
                    timeout=query_timeout_sec,
                )
            except Exception:
                pass
            flush_thread.join(timeout=10)

        for drop_sql in (
            f"DROP VIEW IF EXISTS {table_name}_mv",
            f"DROP TABLE IF EXISTS {table_name}",
            f"DROP TABLE IF EXISTS {dst_table_name}",
        ):
            try:
                node.query(drop_sql, timeout=query_timeout_sec)
            except Exception:
                pass

        if zk is not None:
            try:
                zk.stop()
                zk.close()
            except Exception:
                pass


def test_ordered_bucketed_startup_and_retriable_cleanup(started_cluster):
    """Bucketed ordered startup with `last_processed_path` initializes per-bucket processed
    pointers without Keeper errors or `/failed` state, and a subsequent retryable failure that
    later succeeds as a bucket's max processed file clears its `.retriable` marker in Keeper.
    """
    node = started_cluster.instances["instance"]
    table_name = f"test_ordered_bucketed_start_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    last_file = f"{files_path}/seed_001.csv"
    next_file = f"{files_path}/seed_002.csv"
    later_file = f"{files_path}/seed_003.csv"
    query_timeout_sec = 15
    zk = None

    try:
        put_s3_file_content(started_cluster, last_file, b"1,2,3\n")
        put_s3_file_content(started_cluster, next_file, b"4,5,6\n")

        create_table(
            started_cluster,
            node,
            table_name,
            "ordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "buckets": 4,
                "processing_threads_num": 1,
                "last_processed_path": last_file,
                "s3queue_loading_retries": 5,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
            },
        )
        create_mv(node, table_name, dst_table_name)

        ingested = False
        for _ in range(60):
            if int(node.query(f"SELECT count() FROM {dst_table_name}", timeout=query_timeout_sec).strip()) >= 1:
                ingested = True
                break
            time.sleep(0.5)
        assert ingested, "Bucketed ordered table did not ingest post-watermark file after startup"

        ingested_paths = node.query(
            f"SELECT DISTINCT _path FROM {dst_table_name}", timeout=query_timeout_sec
        ).splitlines()
        assert len(ingested_paths) == 1 and ingested_paths[0].endswith("seed_002.csv"), (
            f"Expected only seed_002.csv to be ingested after last_processed_path, got: {ingested_paths}"
        )

        zk = started_cluster.get_kazoo_client("zoo1")
        failed_path = f"{keeper_path}/failed"
        assert zk.get_children(failed_path) == [], "Expected empty /failed after clean startup"
        for bucket_id in range(4):
            raw, _ = zk.get(f"{keeper_path}/buckets/{bucket_id}/processed")
            bucket_file_path = json.loads(raw.decode()).get("file_path")
            assert bucket_file_path in (last_file, next_file), (
                f"Unexpected bucket {bucket_id} pointer: {bucket_file_path}"
            )

        # Now fail seed_003.csv to create a `.retriable` marker, then repair it so
        # prepareProcessedRequestsImpl advances its bucket pointer and clears the marker.
        put_s3_file_content(started_cluster, later_file, b"invalid,data,here\n")
        marker = None
        for _ in range(60):
            children = zk.get_children(failed_path)
            markers = [name for name in children if name.endswith(".retriable")]
            if markers:
                marker = markers[0]
                break
            time.sleep(0.5)
        assert marker is not None, "Expected .retriable marker for invalid seed_003.csv"

        put_s3_file_content(started_cluster, later_file, b"7,8,9\n")
        repaired_ingested = False
        for _ in range(60):
            if int(node.query(f"SELECT count() FROM {dst_table_name}", timeout=query_timeout_sec).strip()) >= 2:
                repaired_ingested = True
                break
            time.sleep(0.5)
        assert repaired_ingested, "Repaired seed_003.csv was not ingested"

        marker_cleared = False
        for _ in range(60):
            if not zk.get_children(failed_path):
                marker_cleared = True
                break
            time.sleep(0.5)
        assert marker_cleared, (
            f"Expected .retriable marker to be removed in Keeper, remaining: {zk.get_children(failed_path)}"
        )
        bucket_pointers = {
            json.loads(zk.get(f"{keeper_path}/buckets/{bucket_id}/processed")[0].decode()).get("file_path")
            for bucket_id in range(4)
        }
        assert later_file in bucket_pointers, (
            f"Expected {later_file} in bucket processed pointers, got: {bucket_pointers}"
        )
    finally:
        for drop_sql in (
            f"DROP VIEW IF EXISTS {table_name}_mv",
            f"DROP TABLE IF EXISTS {table_name}",
            f"DROP TABLE IF EXISTS {dst_table_name}",
        ):
            try:
                node.query(drop_sql, timeout=query_timeout_sec)
            except Exception:
                pass
        if zk is not None:
            try:
                zk.stop()
                zk.close()
            except Exception:
                pass


def test_terminal_failure_clears_stale_retriable_marker(started_cluster):
    """A terminal mid-file failure when `s3queue_loading_retries` is 0 must remove an existing
    `.retriable` marker in the same commit.
    """
    node = started_cluster.instances["instance"]
    table = f"test_terminal_cleanup_{uuid.uuid4().hex[:8]}"
    dst = f"{table}_dst"
    keeper_path = f"/clickhouse/test_{table}"
    files_path = f"{table}_data"
    zk = started_cluster.get_kazoo_client("zoo1")
    failpoint = "object_storage_queue_fail_in_the_middle_of_file"
    pause_failpoint = "object_storage_queue_pause_before_pull"
    query_timeout_sec = 15

    fmt = "column1 String, column2 String"
    failed_path = f"{keeper_path}/failed"
    processing_path = f"{keeper_path}/processing"
    marker = None
    try:
        create_table(
            started_cluster,
            node,
            table,
            "unordered",
            files_path,
            format=fmt,
            additional_settings={
                "keeper_path": keeper_path,
                "s3queue_loading_retries": 100,
                "failed_files_ttl_sec": 0,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
                "processing_threads_num": 1,
            },
        )
        put_s3_file_content(
            started_cluster,
            f"{files_path}/terminal_cleanup.csv",
            ("a" * 200 + "," + "b" * 200 + "\n").encode() * 200000,
        )
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        create_mv(node, table, dst, format=fmt)

        for _ in range(60):
            if zk.exists(failed_path):
                markers = [name for name in zk.get_children(failed_path) if name.endswith(".retriable")]
                if markers:
                    marker = markers[0]
                    break
            time.sleep(0.5)
        assert marker, "No .retriable marker appeared after initial mid-file failure"

        marker_hash = marker.removesuffix(".retriable")
        terminal_path = f"{failed_path}/{marker_hash}"
        marker_path = f"{failed_path}/{marker}"
        active_processing_path = f"{processing_path}/{marker_hash}"

        # Pause deterministically at the start of an active retry attempt (after claiming /processing
        # under s3queue_loading_retries=100, before the mid-file failure commits) so lowering the limit
        # exercises prepareFailedRequestsImpl(..., retriable=false) rather than claim-time terminalization.
        node.query(f"SYSTEM STOP {table}", timeout=query_timeout_sec)
        stopped_marker = f"StorageS3Queue (default.{table}): Background consumption is stopped"
        stopped = False
        for _ in range(60):
            if node.contains_in_log(stopped_marker):
                stopped = True
                break
            time.sleep(0.5)
        assert stopped, f"{table} did not become idle after SYSTEM STOP"
        assert zk.exists(active_processing_path) is None
        assert zk.exists(marker_path) is not None

        node.query(f"SYSTEM ENABLE FAILPOINT {pause_failpoint}", timeout=query_timeout_sec)
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)
        node.query(f"SYSTEM WAIT FAILPOINT {pause_failpoint} PAUSE", timeout=60)
        assert zk.exists(active_processing_path) is not None, (
            "Expected active processing claim in Keeper while retry attempt is paused"
        )

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = 0",
            timeout=query_timeout_sec,
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {pause_failpoint}", timeout=query_timeout_sec)

        terminalized = False
        for _ in range(60):
            if zk.exists(terminal_path) and not zk.exists(marker_path):
                terminalized = True
                break
            time.sleep(0.5)

        assert terminalized and zk.exists(terminal_path), "Terminal /failed node was not created"
        assert not zk.exists(marker_path), "Stale .retriable marker was not removed"
        assert node.contains_in_log(
            f"File {files_path}/terminal_cleanup.csv failed to process and will not be retried"
        )
    finally:
        for fp in (pause_failpoint, failpoint):
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {fp}", timeout=query_timeout_sec)
            except Exception:
                pass
        for obj in (
            f"DROP VIEW IF EXISTS {table}_mv",
            f"DROP TABLE IF EXISTS {table}",
            f"DROP TABLE IF EXISTS {dst}",
        ):
            try:
                node.query(obj, timeout=query_timeout_sec)
            except Exception:
                pass
        try:
            zk.stop()
            zk.close()
        except Exception:
            pass


def test_processing_path_blocks_retriable_terminalization(started_cluster):
    """An existing `/processing/<hash>` node must prevent premature `.retriable` terminalization."""
    node = started_cluster.instances["instance"]
    table = f"test_processing_guard_{uuid.uuid4().hex[:8]}"
    dst = f"{table}_dst"
    keeper_path = f"/clickhouse/test_{table}"
    files_path = f"{table}_data"
    zk = started_cluster.get_kazoo_client("zoo1")
    query_timeout_sec = 15

    failed_path = f"{keeper_path}/failed"
    processing_path = f"{keeper_path}/processing"
    planted_processing_path = None

    try:
        create_table(
            started_cluster,
            node,
            table,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "s3queue_loading_retries": 100,
                "failed_files_ttl_sec": 0,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
            },
        )
        put_s3_file_content(
            started_cluster,
            f"{files_path}/processing_guard.csv",
            b"not,valid,data\n",
        )
        create_mv(node, table, dst)

        marker = None
        for _ in range(60):
            if zk.exists(failed_path):
                markers = [name for name in zk.get_children(failed_path) if name.endswith(".retriable")]
                if markers:
                    marker = markers[0]
                    break
            time.sleep(0.5)
        assert marker, "No .retriable marker appeared"

        node.query(f"SYSTEM STOP {table}", timeout=query_timeout_sec)
        stopped_marker = f"StorageS3Queue (default.{table}): Background consumption is stopped"
        stopped = False
        for _ in range(60):
            if node.contains_in_log(stopped_marker):
                stopped = True
                break
            time.sleep(0.5)
        assert stopped, f"{table} did not become idle after SYSTEM STOP"

        marker_hash = marker.removesuffix(".retriable")
        marker_path = f"{failed_path}/{marker}"
        terminal_path = f"{failed_path}/{marker_hash}"
        planted_processing_path = f"{processing_path}/{marker_hash}"

        assert not zk.exists(planted_processing_path)
        zk.create(planted_processing_path, b"test-processing-owner", makepath=True)

        node.query(f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = 0", timeout=query_timeout_sec)
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)

        blocked_logged = False
        blocked_marker = f"StorageObjectStorageQueue({keeper_path}): Could not terminalize exhausted retriable marker"
        for _ in range(60):
            if node.contains_in_log(blocked_marker):
                blocked_logged = True
                break
            time.sleep(0.5)
        assert blocked_logged, "Expected terminalization attempt to observe active processing node guard"
        assert zk.exists(marker_path), ".retriable marker was removed while processing node existed"
        assert not zk.exists(terminal_path), "Terminal failed node was created while processing node existed"

        zk.delete(planted_processing_path)
        planted_processing_path = None

        terminalized = False
        for _ in range(60):
            if zk.exists(terminal_path) and not zk.exists(marker_path):
                terminalized = True
                break
            time.sleep(0.5)
        assert terminalized and zk.exists(terminal_path), (
            "Marker did not become terminal after processing node was removed"
        )
        assert not zk.exists(marker_path), (
            ".retriable marker remained after processing node was removed"
        )
    finally:
        if planted_processing_path:
            try:
                if zk.exists(planted_processing_path):
                    zk.delete(planted_processing_path)
            except Exception:
                pass
        for obj in (
            f"DROP VIEW IF EXISTS {table}_mv",
            f"DROP TABLE IF EXISTS {table}",
            f"DROP TABLE IF EXISTS {dst}",
        ):
            try:
                node.query(obj, timeout=query_timeout_sec)
            except Exception:
                pass
        try:
            zk.stop()
            zk.close()
        except Exception:
            pass


def test_replaced_non_exhausted_retriable_marker_not_terminalized(started_cluster):
    """If an exhausted `.retriable` marker is replaced between Keeper reads by a newer
    non-exhausted marker, `tryTerminalizeExhaustedRetriableMarker` must not terminalize it.
    """
    node = started_cluster.instances["instance"]
    table = f"test_marker_replace_{uuid.uuid4().hex[:8]}"
    dst = f"{table}_dst"
    keeper_path = f"/clickhouse/test_{table}"
    files_path = f"{table}_data"
    failpoint = "object_storage_queue_pause_before_retriable_terminalization"
    query_timeout_sec = 15
    zk = started_cluster.get_kazoo_client("zoo1")

    try:
        create_table(
            started_cluster,
            node,
            table,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "s3queue_loading_retries": 5,
                "failed_files_ttl_sec": 0,
                "polling_min_timeout_ms": 5000,
                "polling_max_timeout_ms": 5000,
            },
        )
        file_rel = f"{files_path}/replaced_marker.csv"
        put_s3_file_content(started_cluster, file_rel, b"not,valid,data\n")
        create_mv(node, table, dst)

        failed_path = f"{keeper_path}/failed"
        marker = None
        for _ in range(60):
            if zk.exists(failed_path):
                for zname in zk.get_children(failed_path):
                    if not zname.endswith(".retriable"):
                        continue
                    raw, _ = zk.get(f"{failed_path}/{zname}")
                    payload = json.loads(raw.decode())
                    if payload.get("retries", 0) >= 2:
                        marker = zname
                        break
            if marker:
                break
            time.sleep(0.5)
        assert marker is not None, "Expected .retriable marker with retries >= 2"

        node.query(f"SYSTEM STOP {table}", timeout=query_timeout_sec)
        stopped_marker = f"StorageS3Queue (default.{table}): Background consumption is stopped"
        stopped = False
        for _ in range(60):
            if node.contains_in_log(stopped_marker):
                stopped = True
                break
            time.sleep(0.5)
        assert stopped, f"{table} did not become idle after SYSTEM STOP"

        marker_hash = marker.removesuffix(".retriable")
        marker_path = f"{failed_path}/{marker}"
        terminal_path = f"{failed_path}/{marker_hash}"
        raw, _ = zk.get(marker_path)
        payload = json.loads(raw.decode())
        lowered_limit = int(payload["retries"])

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {lowered_limit}",
            timeout=query_timeout_sec,
        )
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)

        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)

        payload["retries"] = 0
        zk.set(marker_path, json.dumps(payload).encode())

        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)

        skipped_msg = f"Retriable marker for {file_rel} is not exhausted"
        skipped_logged = False
        for _ in range(30):
            if node.contains_in_log(skipped_msg):
                skipped_logged = True
                break
            time.sleep(0.5)
        assert skipped_logged, "Expected replacement check log message before terminalization"
        assert zk.exists(terminal_path) is None, "Non-exhausted replacement marker was falsely terminalized"
        assert zk.exists(marker_path) is not None, "Replacement .retriable marker disappeared unexpectedly"
    finally:
        try:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        except Exception:
            pass
        for obj in (
            f"DROP VIEW IF EXISTS {table}_mv",
            f"DROP TABLE IF EXISTS {table}",
            f"DROP TABLE IF EXISTS {dst}",
        ):
            try:
                node.query(obj, timeout=query_timeout_sec)
            except Exception:
                pass
        try:
            zk.stop()
            zk.close()
        except Exception:
            pass


def test_live_loading_retries_honored_on_existing_metadata_lower(started_cluster):
    """Lowering `s3queue_loading_retries` after `ObjectStorageQueueIFileMetadata` is
    already constructed must not grant an extra retry in `prepareSetProcessingRequests`.
    """
    node = started_cluster.instances["instance"]
    table = f"test_live_lower_{uuid.uuid4().hex[:8]}"
    dst = f"{table}_dst"
    keeper_path = f"/clickhouse/test_{table}"
    files_path = f"{table}_data"
    failed_path = f"{keeper_path}/failed"
    processing_path = f"{keeper_path}/processing"
    failpoint = "object_storage_queue_pause_before_new_file_claim"
    query_timeout_sec = 15
    zk = started_cluster.get_kazoo_client("zoo1")

    try:
        create_table(
            started_cluster,
            node,
            table,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "enable_hash_ring_filtering": 1,
                "s3queue_loading_retries": 100,
                "failed_files_ttl_sec": 0,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
                "polling_backoff_ms": 0,
                "processing_threads_num": 1,
            },
        )
        file_rel = f"{files_path}/bad_live_lower.csv"
        put_s3_file_content(started_cluster, file_rel, b"not,valid,data\n")
        create_mv(node, table, dst)

        marker, _ = _find_retriable_marker(zk, failed_path, file_rel, min_retries=1)
        assert marker is not None, "Expected .retriable marker with retries >= 1"

        _wait_s3queue_stopped(node, table, query_timeout_sec)
        node_hash = marker.removesuffix(".retriable")
        marker_path = f"{failed_path}/{marker}"
        terminal_path = f"{failed_path}/{node_hash}"
        raw, _ = zk.get(marker_path)
        retries_at_pause = int(json.loads(raw.decode())["retries"])
        assert 1 <= retries_at_pause < 100
        assert zk.exists(terminal_path) is None
        assert zk.exists(f"{processing_path}/{node_hash}") is None

        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        assert zk.exists(f"{processing_path}/{node_hash}") is None

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {retries_at_pause}",
            timeout=query_timeout_sec,
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)

        terminal_raw = None
        for _ in range(60):
            if zk.exists(terminal_path) and not zk.exists(marker_path):
                terminal_raw, _ = zk.get(terminal_path)
                break
            time.sleep(0.5)

        assert terminal_raw is not None, (
            "Expected exhausted marker to be terminalized after live lowering"
        )
        final_retries = int(json.loads(terminal_raw.decode())["retries"])
        assert final_retries == retries_at_pause, (
            f"Granted an extra retry attempt after lowering loading_retries to "
            f"{retries_at_pause}: terminal retries={final_retries}"
        )
    finally:
        try:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}", timeout=query_timeout_sec)
        except Exception:
            pass
        for obj in (
            f"DROP VIEW IF EXISTS {table}_mv",
            f"DROP TABLE IF EXISTS {table}",
            f"DROP TABLE IF EXISTS {dst}",
        ):
            try:
                node.query(obj, timeout=query_timeout_sec)
            except Exception:
                pass
        try:
            zk.stop()
            zk.close()
        except Exception:
            pass


def test_live_loading_retries_honored_on_existing_metadata_raise(started_cluster):
    """Raising `s3queue_loading_retries` after `ObjectStorageQueueIFileMetadata` is already
    constructed must allow processing in `prepareSetProcessingRequests`, abort
    terminalization in `tryTerminalizeExhaustedRetriableMarker`, and preserve already-terminal
    `/failed/<hash>` nodes evaluated by `prepareSetProcessingRequests` while batch siblings process.
    """
    node = started_cluster.instances["instance"]
    table = f"test_live_raise_{uuid.uuid4().hex[:8]}"
    dst = f"{table}_dst"
    keeper_path = f"/clickhouse/test_{table}"
    files_path = f"{table}_data"
    failed_path = f"{keeper_path}/failed"
    processing_path = f"{keeper_path}/processing"
    processed_path = f"{keeper_path}/processed"
    claim_failpoint = "object_storage_queue_pause_before_new_file_claim"
    term_failpoint = "object_storage_queue_pause_before_retriable_terminalization"
    query_timeout_sec = 15
    zk = started_cluster.get_kazoo_client("zoo1")

    def get_event_value(event_name):
        res = node.query(
            f"SELECT value FROM system.events WHERE event = '{event_name}'",
            timeout=query_timeout_sec,
        ).strip()
        return int(res) if res else 0

    try:
        create_table(
            started_cluster,
            node,
            table,
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "enable_hash_ring_filtering": 1,
                "s3queue_loading_retries": 100,
                "failed_files_ttl_sec": 0,
                "polling_min_timeout_ms": 1000,
                "polling_max_timeout_ms": 1000,
                "polling_backoff_ms": 0,
                "processing_threads_num": 1,
            },
        )

        # Phase 1: Raise while paused between getFileMetadata() and prepareSetProcessingRequests().
        file_a = f"{files_path}/a_raise_claim.csv"
        put_s3_file_content(started_cluster, file_a, b"not,valid,data\n")
        create_mv(node, table, dst)

        marker_a, _ = _find_retriable_marker(zk, failed_path, file_a, min_retries=1)
        assert marker_a is not None
        _wait_s3queue_stopped(node, table, query_timeout_sec)
        hash_a = marker_a.removesuffix(".retriable")
        raw_a, _ = zk.get(f"{failed_path}/{marker_a}")
        retries_a = int(json.loads(raw_a.decode())["retries"])
        assert 1 <= retries_a < 100
        assert zk.exists(f"{failed_path}/{hash_a}") is None
        assert zk.exists(f"{processing_path}/{hash_a}") is None

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {retries_a}",
            timeout=query_timeout_sec,
        )
        put_s3_file_content(started_cluster, file_a, b"1,2,3\n")
        node.query(
            f"SYSTEM ENABLE FAILPOINT {claim_failpoint}", timeout=query_timeout_sec
        )
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)
        node.query(f"SYSTEM WAIT FAILPOINT {claim_failpoint} PAUSE", timeout=60)
        assert zk.exists(f"{processing_path}/{hash_a}") is None

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {retries_a + 3}",
            timeout=query_timeout_sec,
        )
        node.query(
            f"SYSTEM DISABLE FAILPOINT {claim_failpoint}", timeout=query_timeout_sec
        )

        for _ in range(60):
            if zk.exists(f"{processed_path}/{hash_a}") and (
                int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec))
                >= 1
            ):
                break
            time.sleep(0.5)

        assert zk.exists(f"{processed_path}/{hash_a}") is not None
        assert zk.exists(f"{failed_path}/{hash_a}") is None
        assert zk.exists(f"{failed_path}/{marker_a}") is None
        assert (
            int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec)) == 1
        )

        # Phase 2: Raise while paused inside tryTerminalizeExhaustedRetriableMarker().
        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = 100",
            timeout=query_timeout_sec,
        )
        file_b = f"{files_path}/b_raise_term.csv"
        put_s3_file_content(started_cluster, file_b, b"still,not,valid\n")
        marker_b, _ = _find_retriable_marker(zk, failed_path, file_b, min_retries=1)
        assert marker_b is not None
        _wait_s3queue_stopped(node, table, query_timeout_sec)
        hash_b = marker_b.removesuffix(".retriable")
        raw_b, _ = zk.get(f"{failed_path}/{marker_b}")
        retries_b = int(json.loads(raw_b.decode())["retries"])
        assert 1 <= retries_b < 100
        assert zk.exists(f"{failed_path}/{hash_b}") is None
        assert zk.exists(f"{processing_path}/{hash_b}") is None

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {retries_b}",
            timeout=query_timeout_sec,
        )
        put_s3_file_content(started_cluster, file_b, b"4,5,6\n")
        node.query(
            f"SYSTEM ENABLE FAILPOINT {term_failpoint}", timeout=query_timeout_sec
        )
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)
        node.query(f"SYSTEM WAIT FAILPOINT {term_failpoint} PAUSE", timeout=60)
        assert zk.exists(f"{processing_path}/{hash_b}") is None

        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = {retries_b + 3}",
            timeout=query_timeout_sec,
        )
        node.query(
            f"SYSTEM DISABLE FAILPOINT {term_failpoint}", timeout=query_timeout_sec
        )

        for _ in range(60):
            if zk.exists(f"{processed_path}/{hash_b}") and (
                int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec))
                >= 2
            ):
                break
            time.sleep(0.5)

        assert zk.exists(f"{processed_path}/{hash_b}") is not None
        assert zk.exists(f"{failed_path}/{hash_b}") is None
        assert zk.exists(f"{failed_path}/{marker_b}") is None
        assert (
            int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec)) == 2
        )
        assert node.contains_in_log(
            f"Retriable marker for {file_b} is not exhausted"
        )

        # Phase 3: Terminal `/failed/<hash>` appearing after listing must be skipped in
        # prepareSetProcessingRequests even when loading_retries is raised, without failing
        # the batch claim for its sibling `d_canary.csv`.
        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = 100",
            timeout=query_timeout_sec,
        )
        file_c = f"{files_path}/c_terminal.csv"
        file_d = f"{files_path}/d_canary.csv"
        put_s3_file_content(started_cluster, file_c, b"terminal,bad,row\n")
        marker_c, _ = _find_retriable_marker(zk, failed_path, file_c, min_retries=1)
        assert marker_c is not None
        _wait_s3queue_stopped(node, table, query_timeout_sec)
        hash_c = marker_c.removesuffix(".retriable")
        raw_c, _ = zk.get(f"{failed_path}/{marker_c}")
        assert 1 <= int(json.loads(raw_c.decode())["retries"]) < 100
        assert zk.exists(f"{failed_path}/{hash_c}") is None
        assert zk.exists(f"{processing_path}/{hash_c}") is None

        put_s3_file_content(started_cluster, file_d, b"10,20,30\n")
        node.query(
            f"SYSTEM ENABLE FAILPOINT {claim_failpoint}", timeout=query_timeout_sec
        )
        node.query(f"SYSTEM START {table}", timeout=query_timeout_sec)
        node.query(f"SYSTEM WAIT FAILPOINT {claim_failpoint} PAUSE", timeout=60)
        assert zk.exists(f"{processing_path}/{hash_c}") is None

        terminal_c_path = f"{failed_path}/{hash_c}"
        zk.delete(f"{failed_path}/{marker_c}")
        zk.create(terminal_c_path, raw_c)
        _, before_c_stat = zk.get(terminal_c_path)
        put_s3_file_content(started_cluster, file_c, b"7,8,9\n")
        node.query(
            f"ALTER TABLE {table} MODIFY SETTING s3queue_loading_retries = 200",
            timeout=query_timeout_sec,
        )
        batch_fail_before = get_event_value("ObjectStorageQueueFailedToBatchSetProcessing")
        claim_fail_before = get_event_value("ObjectStorageQueueTrySetProcessingFailed")
        terminal_skip_msg = f"File {file_c} has terminal failed state in Keeper"
        terminal_skip_before = node.count_in_log(terminal_skip_msg)
        node.query(
            f"SYSTEM DISABLE FAILPOINT {claim_failpoint}", timeout=query_timeout_sec
        )

        hash_d = node.query(
            f"SELECT sipHash64('{file_d}')", timeout=query_timeout_sec
        ).strip()
        for _ in range(60):
            if zk.exists(f"{processed_path}/{hash_d}") and (
                int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec))
                >= 3
            ):
                break
            time.sleep(0.5)

        assert zk.exists(f"{processed_path}/{hash_d}") is not None
        assert (
            int(node.query(f"SELECT count() FROM {dst}", timeout=query_timeout_sec)) == 3
        )
        assert (
            int(
                node.query(
                    f"SELECT sum(column1) FROM {dst}", timeout=query_timeout_sec
                )
            )
            == 15
        )
        assert zk.exists(f"{processed_path}/{hash_c}") is None
        assert zk.exists(terminal_c_path) is not None
        _, after_c_stat = zk.get(terminal_c_path)
        assert after_c_stat.czxid == before_c_stat.czxid
        assert (
            node.count_in_log(terminal_skip_msg) > terminal_skip_before
        ), f"Expected {file_c} to reach terminal-state guard in prepareSetProcessingRequests"
        assert (
            get_event_value("ObjectStorageQueueFailedToBatchSetProcessing")
            == batch_fail_before
        )
        assert (
            get_event_value("ObjectStorageQueueTrySetProcessingFailed")
            == claim_fail_before
        )
    finally:
        for fp in (claim_failpoint, term_failpoint):
            try:
                node.query(f"SYSTEM DISABLE FAILPOINT {fp}", timeout=query_timeout_sec)
            except Exception:
                pass
        for obj in (
            f"DROP VIEW IF EXISTS {table}_mv",
            f"DROP TABLE IF EXISTS {table}",
            f"DROP TABLE IF EXISTS {dst}",
        ):
            try:
                node.query(obj, timeout=query_timeout_sec)
            except Exception:
                pass
        try:
            zk.stop()
            zk.close()
        except Exception:
            pass
