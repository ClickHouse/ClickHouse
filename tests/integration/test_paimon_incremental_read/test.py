# coding: utf-8

import os
import threading
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster, get_docker_compose_path, run_and_check

DOCKER_COMPOSE_PATH = get_docker_compose_path()

INCREMENTAL_WRITER_JAR = "/opt/paimon/paimon-incremental-writer.jar"
CLICKHOUSE_WORKDIR = "/var/lib/clickhouse"
USER_FILES_PATH = f"{CLICKHOUSE_WORKDIR}/user_files"

CH_TABLE_NAME = "paimon_inc_read"
CH_TABLE_NAME_WITH_LIMIT = "paimon_inc_read_with_limit"
CH_TABLE_NAME_AT_MOST_ONCE = "paimon_inc_read_at_most_once"
CH_TABLE_NAME_SESSION_LOSS = "paimon_inc_read_session_loss"
CH_TABLE_NAME_MONOTONIC = "paimon_inc_read_monotonic"
CH_TABLE_NAME_OPERATOR_RESET = "paimon_inc_read_operator_reset"
CH_TABLE_NAME_CURSOR_AHEAD = "paimon_inc_read_cursor_ahead"
CH_TABLE_NAME_REUSED_AT_CURSOR = "paimon_inc_read_reused_at_cursor"
CH_TABLE_NAME_REUSED_BELOW_HEAD = "paimon_inc_read_reused_below_head"
CH_TABLE_NAME_TRANSIENT_ERROR = "paimon_inc_read_transient_error"
CH_TABLE_NAME_CONCURRENT = "paimon_inc_read_concurrent"
CH_TABLE_NAME_EXPIRED = "paimon_inc_read_expired"
CH_TABLE_NAME_HOLE = "paimon_inc_read_hole"
CH_TABLE_NAME_EXPIRED_PREFIX = "paimon_inc_read_expired_prefix"
CH_MV_PAIMON_TABLE = "paimon_mv_source"
CH_MV_MERGETREE_TABLE = "paimon_mv_dest"
CH_MV_NAME = "paimon_refresh_mv"
CH_TABLE_NAME_ACTIVATE_RECLAIM = "paimon_inc_read_activate_reclaim"
CH_TABLE_NAME_NON_INCREMENTAL_REWIND = "paimon_non_inc_read_rewind"

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    stay_alive=True,
    with_zookeeper=True,
    main_configs=["configs/zookeeper.xml", "configs/config.xml"],
    macros={"shard": "s1", "replica": "r1"},
)

cluster.base_cmd.extend(
    ["--file", os.path.join(DOCKER_COMPOSE_PATH, "docker_compose_paimon_incremental_writer.yml")]
)


def wait_for_container(cluster, service_name, timeout=60):
    docker_id = cluster.get_instance_docker_id(service_name)
    container = cluster.get_docker_handle(docker_id)
    start = time.time()
    while time.time() - start < timeout:
        info = container.client.api.inspect_container(container.name)
        if info["State"]["Running"]:
            return
        time.sleep(1)
    raise Exception(f"Container {service_name} did not start in {timeout}s")


@pytest.fixture(scope="module")
def started_cluster():
    cluster.start()
    try:
        wait_for_container(cluster, "paimon-incremental-writer")
        yield cluster
    finally:
        cluster.shutdown()


def _wait_until_query_result(
    query: str,
    expected: str,
    *,
    database: str,
    retries: int = 30,
    sleep_seconds: float = 0.5,
):
    last_result = ""
    for _ in range(retries):
        last_result = node.query(query, database=database)
        if last_result == expected:
            return
        time.sleep(sleep_seconds)

    raise AssertionError(
        f"Unexpected result for query: {query}\nExpected: {expected!r}\nActual: {last_result!r}"
    )


def _run_writer(
    container_id: str,
    *,
    warehouse_uri: str,
    start_id: int,
    rows_per_commit: int,
    commit_times: int,
) -> None:
    writer_cmd = (
        f"java -jar {INCREMENTAL_WRITER_JAR} "
        f'"{warehouse_uri}" "test" "test_table" "{start_id}" "{rows_per_commit}" "{commit_times}"'
    )
    run_and_check(
        [f"docker exec {container_id} bash -c '{writer_cmd}'"],
        shell=True,
    )


def _create_clickhouse_table_for_paimon_incremental_read(
    table_name: str,
    table_path: str,
    refresh_interval_sec: int = 1,
    keeper_path: str = "/clickhouse/tables/{uuid}",
):
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC;")
    node.query(
        "CREATE TABLE {table_name} "
        "ENGINE = PaimonLocal('{table_path}') "
        "SETTINGS "
        "paimon_incremental_read = 1, "
        "paimon_keeper_path = '{keeper_path}', "
        "paimon_replica_name = '{{replica}}', "
        "paimon_metadata_refresh_interval_sec = {refresh_interval_sec}".format(
            table_name=table_name,
            table_path=table_path,
            keeper_path=keeper_path,
            refresh_interval_sec=refresh_interval_sec,
        ),
        settings={"enable_paimon_storage_engine": 1},
    )


def _clean_warehouse(container_id: str, warehouse_dir: str):
    run_and_check(
        [f'docker exec {container_id} bash -c "rm -rf {warehouse_dir}"'],
        shell=True,
    )


def _warehouse_shell(container_id: str, command: str):
    run_and_check([f"docker exec {container_id} bash -c '{command}'"], shell=True)


def _wait_for_znode(zk, path: str, *, present: bool = True, timeout: float = 60):
    deadline = time.monotonic() + timeout
    while (zk.exists(path) is not None) != present:
        assert time.monotonic() < deadline, (
            f"znode {path} was still {'absent' if present else 'present'} after {timeout}s"
        )
        time.sleep(0.2)


def _drain_baseline(count_query: str, warm_up_rows: str):
    """Consume the warm-up snapshot so the stream starts from a known watermark."""
    _wait_until_query_result(count_query, warm_up_rows, database="default")
    _wait_until_query_result(count_query, "0\n", database="default")


def test_paimon_incremental_read_via_paimon_table_engine(started_cluster):
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_inc"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{USER_FILES_PATH}/{warehouse_name}/test.db/test_table"

    _clean_warehouse(writer_container_id, warehouse_dir)

    # Warm-up commit: ensure there is at least one parquet file so schema can be inferred.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)

    _create_clickhouse_table_for_paimon_incremental_read(CH_TABLE_NAME, table_path)

    # Consume warm-up snapshot and reset incremental state baseline.
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "1\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "0\n",
        database="default",
    )

    # First snapshot: 10 rows.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "10\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "0\n",
        database="default",
    )

    # Second snapshot: another 10 rows.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=11, rows_per_commit=10, commit_times=1)
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "10\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME}",
        "0\n",
        database="default",
    )

    # Targeted snapshot reads are deterministic and do not advance stream state.
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME} SETTINGS paimon_target_snapshot_id=2",
        "10\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME} SETTINGS paimon_target_snapshot_id=2",
        "10\n",
        database="default",
    )

    # max_consume_snapshots limit: consume at most 2 snapshots per query.
    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME} SYNC;")
    _clean_warehouse(writer_container_id, warehouse_dir)

    # Recreate clean Paimon table with one warm-up snapshot for schema inference.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(CH_TABLE_NAME_WITH_LIMIT, table_path)

    # Consume warm-up snapshot before testing max_consume_snapshots behavior.
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME_WITH_LIMIT}",
        "1\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME_WITH_LIMIT}",
        "0\n",
        database="default",
    )

    # Produce 3 snapshots, each snapshot contains 10 rows.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=3)
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME_WITH_LIMIT} SETTINGS max_consume_snapshots=2",
        "20\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME_WITH_LIMIT} SETTINGS max_consume_snapshots=2",
        "10\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_TABLE_NAME_WITH_LIMIT} SETTINGS max_consume_snapshots=2",
        "0\n",
        database="default",
    )

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME} SYNC;")
    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_WITH_LIMIT} SYNC;")


def test_paimon_incremental_read_at_most_once_on_crash(started_cluster):
    """Pins the at-most-once delivery semantics: the Keeper watermark advances
    at file-collection time, before the batch is delivered, so a crash inside
    that window loses the batch. The `paimon_incremental_read_pause_after_watermark_commit`
    failpoint pauses exactly inside the window; the test observes the committed
    watermark advance in Keeper while the read is paused, kills the server, and
    asserts the batch was never delivered — while the rows still exist in the
    table itself. This test flips the day delivery becomes at-least-once."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_amo"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{USER_FILES_PATH}/{warehouse_name}/test.db/test_table"
    # Unique per run: committed_snapshot persists in Keeper, so a rerun
    # against the same cluster must not inherit a failed run's watermark.
    # A test-local value stays constant across the in-test server restart.
    keeper_path = f"/clickhouse/paimon_at_most_once_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)

    # Warm-up commit (snapshot 1), consumed to establish the baseline.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_AT_MOST_ONCE, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_AT_MOST_ONCE}"
    _wait_until_query_result(count_query, "1\n", database="default")
    _wait_until_query_result(count_query, "0\n", database="default")

    node.query(
        "SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_after_watermark_commit"
    )

    # Snapshot 2: the batch that will be lost.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

    # The read commits the watermark, then pauses inside the window.
    reader_result = {}
    reader = threading.Thread(
        target=lambda: reader_result.update(
            zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
        )
    )
    reader.start()
    restarted = False
    try:
        zk = cluster.get_kazoo_client("zoo1")
        try:
            deadline = time.monotonic() + 60
            while zk.get(f"{keeper_path}/committed_snapshot")[0] != b"2":
                assert time.monotonic() < deadline, "watermark never advanced"
                time.sleep(0.5)
        finally:
            zk.stop()

        # The reader must still be blocked at the failpoint: if it already
        # returned, the pause did not happen and this test proves nothing.
        assert reader.is_alive(), (
            f"the reader returned before the kill — the failpoint did not "
            f"pause inside the window: {reader_result!r}"
        )

        # Crash inside the window: watermark committed, batch not delivered.
        node.restart_clickhouse(kill=True)
        restarted = True
    finally:
        # The failpoint is process-global and PAUSEABLE: if we failed before
        # the kill, the server is still running with it armed and the reader
        # is still blocked on it — disarm it so neither this reader thread
        # nor the next test hangs. After a kill-restart it is gone anyway.
        if not restarted:
            node.query(
                "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_after_watermark_commit"
            )
        reader.join(timeout=60)
        assert not reader.is_alive(), "the reader thread never finished"
    # The killed reader must never have delivered the 10-row batch.
    assert reader_result.get("out") != "10\n", (
        f"the batch was delivered despite the kill: {reader_result!r}"
    )

    # The killed server never closed its Keeper session, so its ephemeral
    # processing lock lingers until the session expires; wait for it to go
    # away so the drain below does not hit a lock-conflict error.
    zk = cluster.get_kazoo_client("zoo1")
    try:
        deadline = time.monotonic() + 60
        while zk.exists(f"{keeper_path}/processing_lock") is not None:
            assert time.monotonic() < deadline, "stale processing lock never expired"
            time.sleep(0.5)
    finally:
        zk.stop()

    # The batch is lost (at-most-once): the stream has nothing pending,
    # although the rows themselves are still in the table.
    _wait_until_query_result(count_query, "0\n", database="default", retries=120)
    assert node.query(f"SELECT count() FROM paimonLocal('{table_path}')") == "11\n"

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_AT_MOST_ONCE} SYNC;")


def test_paimon_incremental_read_session_loss_fails_loudly(started_cluster):
    """A read cannot borrow the replacement Keeper session after losing its own.

    Reader A is parked after collecting snapshot 2 but before committing its watermark.
    `SYSTEM RECONNECT ZOOKEEPER` then closes the session that owns A's processing lock.
    Reader B establishes a new session, consumes snapshot 2 and advances the watermark.
    When A resumes, it must fail without delivering the same snapshot again or changing
    B's watermark. This directly reproduces the session-replacement race fixed by the
    session-pinned `PaimonProcessingLock`."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_session_loss"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_session_loss_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_SESSION_LOSS, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_SESSION_LOSS}"
    _drain_baseline(count_query, "1\n")

    node.query(
        "SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
    )
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

    reader_result = {}
    reader = threading.Thread(
        target=lambda: reader_result.update(
            zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
        )
    )
    reader.start()

    zk = cluster.get_kazoo_client("zoo1")
    try:
        lock_path = f"{keeper_path}/processing_lock"
        node.query(
            "SYSTEM WAIT FAILPOINT "
            "paimon_incremental_read_pause_before_watermark_commit PAUSE",
            timeout=60,
        )
        assert reader.is_alive(), (
            f"reader A returned before its Keeper session was replaced: {reader_result!r}"
        )
        _wait_for_znode(zk, lock_path, present=True)

        old_session_id = int(
            node.query(
                "SELECT client_id FROM system.zookeeper_connection WHERE name = 'default'"
            ).strip()
        )

        # Close the real session that A acquired the lock with. Keeper removes its
        # ephemeral lock; B must establish a new session through the normal read path.
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        _wait_for_znode(zk, lock_path, present=False)

        competing_out, competing_error = node.query_and_get_answer_with_error(count_query)
        assert not competing_error, f"reader B failed after reconnect: {competing_error!r}"
        assert competing_out == "10\n", (
            f"reader B did not consume snapshot 2: {competing_out!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"2"

        new_session_id = int(
            node.query(
                "SELECT client_id FROM system.zookeeper_connection WHERE name = 'default'"
            ).strip()
        )
        assert new_session_id != old_session_id, (
            "`SYSTEM RECONNECT ZOOKEEPER` did not replace the Keeper session"
        )

        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        reader.join(timeout=120)
        assert not reader.is_alive(), "the reader thread never finished"

        assert reader_result.get("err"), (
            f"reader A succeeded through reader B's Keeper session: {reader_result!r}"
        )
        assert reader_result.get("out") != "10\n", (
            f"reader A delivered snapshot 2 after losing its session: {reader_result!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"2", (
            "reader A changed the watermark committed by reader B"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        zk.stop()
        reader.join(timeout=60)

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_SESSION_LOSS} SYNC;")


def test_paimon_incremental_read_watermark_is_monotonic(started_cluster):
    """The watermark must never move backwards.

    A read is parked before its commit while the watermark is advanced underneath it,
    so its own commit would move the cursor back and re-deliver snapshots that were
    already acknowledged. It must fail instead.

    The read holds `processing_lock` at that point, so a competing consumer cannot be
    what moves the cursor - it could not acquire the lock. What reaches the cursor
    anyway is the documented operator recovery, `set '<paimon_keeper_path>/committed_snapshot'`,
    which is a plain Keeper write and does not consult the lock. Conditioning the commit
    on the watermark the read started from is the only thing standing between that and
    a silently rewound cursor. The opposite direction, an operator moving the cursor
    back, is `test_paimon_incremental_read_operator_reset_is_not_overwritten`."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_monotonic"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_monotonic_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_MONOTONIC, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_MONOTONIC}"
    _drain_baseline(count_query, "1\n")

    node.query(
        "SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
    )
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

    reader_result = {}
    reader = threading.Thread(
        target=lambda: reader_result.update(
            zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
        )
    )
    reader.start()

    zk = cluster.get_kazoo_client("zoo1")
    try:
        node.query(
            "SYSTEM WAIT FAILPOINT "
            "paimon_incremental_read_pause_before_watermark_commit PAUSE",
            timeout=60,
        )
        assert reader.is_alive(), (
            f"the reader returned before the watermark was moved: {reader_result!r}"
        )
        # An operator resets the cursor forward while this read is in flight.
        zk.set(f"{keeper_path}/committed_snapshot", b"2")

        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        reader.join(timeout=120)
        assert not reader.is_alive(), "the reader thread never finished"

        assert "INVALID_STATE" in reader_result.get("err", ""), (
            f"the watermark was allowed to move backwards: {reader_result!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"2"
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        zk.stop()
        reader.join(timeout=60)

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_MONOTONIC} SYNC;")


def test_paimon_incremental_read_operator_reset_is_not_overwritten(started_cluster):
    """An operator rewinding the cursor mid-read wins over the read's commit.

    A read is parked before its commit while an operator moves the cursor *back* to
    re-read a snapshot. The read's own commit is still forward of the rewound value,
    so a plain monotonicity check would let it through and silently discard the
    rewind. The commit is conditioned on the watermark the read started from, so it
    must fail, deliver nothing, and leave the next read to resume from the rewind."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_operator_reset"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_operator_reset_{uuid.uuid4().hex}"

    # Snapshots 1 and 2 with one row each; the initial full read consumes both.
    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=2)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_OPERATOR_RESET, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_OPERATOR_RESET}"
    _drain_baseline(count_query, "2\n")

    zk = cluster.get_kazoo_client("zoo1")
    assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"2"

    node.query(
        "SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
    )
    # Snapshot 3 with ten rows: the parked read collects it and would commit 3.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=2, rows_per_commit=10, commit_times=1)

    reader_result = {}
    reader = threading.Thread(
        target=lambda: reader_result.update(
            zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
        )
    )
    reader.start()

    try:
        node.query(
            "SYSTEM WAIT FAILPOINT "
            "paimon_incremental_read_pause_before_watermark_commit PAUSE",
            timeout=60,
        )
        assert reader.is_alive(), (
            f"the reader returned before the cursor was rewound: {reader_result!r}"
        )
        # An operator rewinds the cursor to re-read snapshot 2 while this read is in flight.
        zk.set(f"{keeper_path}/committed_snapshot", b"1")

        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        reader.join(timeout=120)
        assert not reader.is_alive(), "the reader thread never finished"

        assert "INVALID_STATE" in reader_result.get("err", ""), (
            f"the read committed over the operator's rewind: {reader_result!r}"
        )
        assert "modified externally" in reader_result["err"], (
            f"the error does not say the cursor was changed externally: {reader_result!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"1", (
            "the operator's rewind was overwritten"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_watermark_commit"
        )
        reader.join(timeout=60)

    try:
        # The failed read delivered nothing, so the next one resumes from the rewind:
        # snapshot 2 (one row) again, plus snapshot 3 (ten rows).
        _wait_until_query_result(count_query, "11\n", database="default")
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3"
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_OPERATOR_RESET} SYNC;")


def test_paimon_incremental_read_cursor_ahead_of_warehouse(started_cluster):
    """A cursor left ahead of the warehouse must fail, not report "no new data".

    The warehouse is rewound below the committed watermark. Reporting an empty
    result here (which a plain `committed >= latest` comparison does) silently and
    permanently drops every later commit at an id below the stale watermark."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_cursor_ahead"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_cursor_ahead_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_CURSOR_AHEAD, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_CURSOR_AHEAD}"
    _drain_baseline(count_query, "1\n")

    # Snapshots 2 and 3, both consumed: the watermark reaches 3.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=2)
    _wait_until_query_result(count_query, "20\n", database="default")

    zk = cluster.get_kazoo_client("zoo1")
    try:
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3"

        # Drop the top of the snapshot range so it ends below the cursor. No Paimon
        # operation produces this: expiration removes a prefix, and rollback lowers the
        # LATEST hint before deleting anything (RollbackHelper.cleanSnapshots), so a
        # rollback that died mid-way leaves LATEST too low, never too high. Getting the
        # cursor ahead of the warehouse is out-of-band by nature anyway - no Paimon
        # operation knows the Keeper cursor exists - so the state is built by hand.
        #
        # LATEST is deliberately left at 3 rather than lowered with the deletion, which
        # makes this a torn state on purpose: getLatestTableSnapshotInfo has to notice the
        # hint is stale and fall back to listing instead of trusting it.
        _warehouse_shell(
            writer_container_id,
            f"rm -f {table_path}/snapshot/snapshot-2 {table_path}/snapshot/snapshot-3",
        )

        deadline = time.monotonic() + 60
        error = ""
        while time.monotonic() < deadline:
            error = node.query_and_get_answer_with_error(count_query)[1]
            if error:
                break
            time.sleep(0.5)

        assert "INVALID_STATE" in error, (
            f"a cursor ahead of the warehouse was silently reported as no new data: {error!r}"
        )
        assert "clickhouse-keeper-client" in error, (
            f"the error does not tell the operator how to recover: {error!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3", (
            "the failing read modified the cursor"
        )

        # The documented recovery: point the cursor at the warehouse's current head.
        zk.set(f"{keeper_path}/committed_snapshot", b"1")
        _wait_until_query_result(count_query, "0\n", database="default")
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_CURSOR_AHEAD} SYNC;")


def _consume_three_snapshots_then_rewind(zk, table_name: str, warehouse_name: str, reused_commits: int):
    """Consumes snapshots 1..3, restores a byte copy of the table taken at snapshot 1 and
    appends `reused_commits` snapshots, which get ids 2, 3, ... again. The copy keeps
    schema-0, so the table identity check cannot see the restore."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    backup_path = f"/tmp/{warehouse_name}_backup"
    keeper_path = f"/clickhouse/paimon_{warehouse_name}_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(table_name, table_path, keeper_path=keeper_path)
    count_query = f"SELECT count() FROM {table_name}"
    _drain_baseline(count_query, "1\n")

    _warehouse_shell(writer_container_id, f"rm -rf {backup_path} && cp -a {table_path} {backup_path}")
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=2)
    _wait_until_query_result(count_query, "20\n", database="default")
    assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3"

    _warehouse_shell(writer_container_id, f"rm -rf {table_path} && cp -a {backup_path} {table_path}")
    _run_writer(
        writer_container_id, warehouse_uri=warehouse_uri, start_id=100, rows_per_commit=10, commit_times=reused_commits
    )
    return writer_container_id, warehouse_uri, table_path, keeper_path, count_query


def _wait_for_reused_snapshot_id_error(count_query: str) -> str:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        out, error = node.query_and_get_answer_with_error(count_query)
        if error:
            assert "INVALID_STATE" in error, f"unexpected error: {error!r}"
            assert "reused snapshot ids" in error, f"not the reused snapshot id error: {error!r}"
            assert "clickhouse-keeper-client" in error, (
                f"the error does not tell the operator how to recover: {error!r}"
            )
            return error
        assert out == "0\n", (
            f"the snapshots at the reused ids were skipped, the read returned {out!r}"
        )
        time.sleep(0.5)
    raise AssertionError("the snapshots at the reused ids were silently reported as no new data")


def test_paimon_incremental_read_reused_snapshot_id_at_cursor(started_cluster):
    """After a rewind the writer re-creates snapshot 2, then snapshot 3 while a read is pinned at 2, below the cursor (3).
    The cursor then equals the warehouse head again but points at a snapshot it never consumed."""
    zk = cluster.get_kazoo_client("zoo1")
    try:
        writer_container_id, warehouse_uri, _, keeper_path, count_query = _consume_three_snapshots_then_rewind(
            zk, CH_TABLE_NAME_REUSED_AT_CURSOR, "warehouse_reused_at_cursor", reused_commits=1
        )

        # A read pinned at the new head 2, below the cursor, while the writer reuses the cursor's id 3.
        node.query("SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock")
        parked_result = {}
        parked = threading.Thread(
            target=lambda: parked_result.update(
                zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
            )
        )
        parked.start()
        node.query("SYSTEM WAIT FAILPOINT paimon_incremental_read_pause_before_processing_lock PAUSE", timeout=60)
        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=110, rows_per_commit=10, commit_times=1)
        node.query("SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock")
        parked.join(timeout=120)
        assert not parked.is_alive(), "the parked reader never finished"
        assert "reused snapshot ids" in parked_result.get("err", ""), (
            f"a read pinned below the cursor missed the reused cursor id: {parked_result!r}"
        )

        _wait_for_reused_snapshot_id_error(count_query)
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3", (
            "the failing read modified the cursor"
        )

        # Setting the cursor by hand, here to its current value, accepts the loss.
        zk.set(f"{keeper_path}/committed_snapshot", b"3")
        out, error = node.query_and_get_answer_with_error(count_query)
        assert not error and out == "0\n", f"a cursor set by hand was not trusted: {(out, error)!r}"

        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=200, rows_per_commit=10, commit_times=1)
        _wait_until_query_result(count_query, "10\n", database="default")

        committed_path = f"{keeper_path}/committed_snapshot"
        identity_path = f"{keeper_path}/committed_snapshot_identity"

        def assert_identity_bound():
            assert zk.exists(identity_path).mzxid == zk.exists(committed_path).mzxid, (
                "the read that advanced the cursor did not record which snapshot it points at"
            )

        # The read that advanced a cursor set by hand records its snapshot again.
        assert_identity_bound()

        # Deleting the cursor means a full re-read: 1 + 2 * 10 + 10 rows.
        zk.delete(committed_path)
        out, error = node.query_and_get_answer_with_error(count_query)
        assert not error and out == "31\n", f"deleting the cursor did not give a full re-read: {(out, error)!r}"
        assert zk.get(committed_path)[0] == b"4"
        assert_identity_bound()

        # A cursor written by an older version has no identity node.
        zk.delete(identity_path)
        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=300, rows_per_commit=10, commit_times=1)
        _wait_until_query_result(count_query, "10\n", database="default")
        assert zk.get(committed_path)[0] == b"5"
        assert_identity_bound()
    finally:
        node.query("SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock")
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_REUSED_AT_CURSOR} SYNC;")


def test_paimon_incremental_read_reused_snapshot_id_below_head(started_cluster):
    """After a rewind the writer re-creates snapshots 2, 3 and 4. Reading only what is above
    the cursor (3) would deliver 4 and lose 2 and 3."""
    zk = cluster.get_kazoo_client("zoo1")
    try:
        writer_container_id, warehouse_uri, table_path, keeper_path, count_query = (
            _consume_three_snapshots_then_rewind(
                zk, CH_TABLE_NAME_REUSED_BELOW_HEAD, "warehouse_reused_below_head", reused_commits=3
            )
        )

        _wait_for_reused_snapshot_id_error(count_query)
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3", (
            "the failing read modified the cursor"
        )

        # Read every snapshot written since the rewind: the warehouse was rewound to snapshot 1.
        zk.set(f"{keeper_path}/committed_snapshot", b"1")
        _wait_until_query_result(count_query, "30\n", database="default")
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"4"
        out, error = node.query_and_get_answer_with_error(count_query)
        assert not error and out == "0\n", f"a cursor advanced by a read was rejected: {(out, error)!r}"

        # Paimon expires the snapshot under the cursor: there is nothing left to compare,
        # and a consumer behind retention keeps reading.
        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=300, rows_per_commit=10, commit_times=2)
        snapshot_dir = f"{table_path}/snapshot"
        _warehouse_shell(
            writer_container_id,
            f"rm -f {snapshot_dir}/snapshot-1 {snapshot_dir}/snapshot-2 {snapshot_dir}/snapshot-3 "
            f"{snapshot_dir}/snapshot-4 {snapshot_dir}/snapshot-5 && printf 6 > {snapshot_dir}/EARLIEST",
        )
        out, error = node.query_and_get_answer_with_error(count_query)
        assert not error, f"an expired cursor snapshot was treated as an error: {error!r}"
        assert out == "10\n", f"expected only snapshot 6, got {out!r}"
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"6"
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_REUSED_BELOW_HEAD} SYNC;")


def test_paimon_incremental_read_transient_error_does_not_burn_snapshot(started_cluster):
    """A snapshot that fails to load must not be mistaken for an expired one.

    Only snapshots below the warehouse's earliest id are legitimately gone. Any
    other failure is real: advancing the watermark past it would drop a committed
    snapshot permanently, so the read must fail and stay retryable."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_transient"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_transient_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_TRANSIENT_ERROR, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_TRANSIENT_ERROR}"
    _drain_baseline(count_query, "1\n")

    # Snapshots 2 and 3 are pending. Snapshot 2 is corrupted while 3 stays intact, so the
    # failure happens inside the incremental scan rather than while resolving the latest
    # snapshot. Snapshot 1 is still present, so 2 is above the warehouse's earliest id and
    # cannot have been expired.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=2)
    snapshot_file = f"{table_path}/snapshot/snapshot-2"
    # The backup is kept outside `snapshot/`, so that listing the snapshot directory never
    # sees it as a snapshot.
    snapshot_backup = f"{table_path}/snapshot-2.bak"
    _warehouse_shell(writer_container_id, f"cp {snapshot_file} {snapshot_backup}")
    _warehouse_shell(writer_container_id, f"echo not-json > {snapshot_file}")

    zk = cluster.get_kazoo_client("zoo1")
    try:
        deadline = time.monotonic() + 60
        error = ""
        while time.monotonic() < deadline:
            error = node.query_and_get_answer_with_error(count_query)[1]
            if error:
                break
            time.sleep(0.5)

        assert error, "an unreadable snapshot was silently skipped"
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"1", (
            "the watermark advanced past a snapshot that could not be read"
        )
        # The raw backend error alone does not say which table stalled or how to move on.
        assert "snapshot 2" in error, (
            f"the error does not name the snapshot that could not be read: {error!r}"
        )
        assert "clickhouse-keeper-client" in error, (
            f"the error does not tell the operator how to abandon the snapshot: {error!r}"
        )

        # The snapshot becomes readable again: nothing was lost.
        _warehouse_shell(writer_container_id, f"mv {snapshot_backup} {snapshot_file}")
        _wait_until_query_result(count_query, "20\n", database="default", retries=120)
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3"
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_TRANSIENT_ERROR} SYNC;")


def test_paimon_incremental_read_concurrent_reader_is_not_a_rewind(started_cluster):
    """Another consumer getting ahead of us is not a rewound warehouse.

    A read pins its snapshot state during analysis but reads the watermark at
    execution time, under the processing lock. A second consumer sharing the cursor
    can complete a whole poll in that gap and leave the watermark above the pinned
    state without anything being rolled back. Reporting that as a rewind would be a
    false alarm, and the recovery command in that error would rewind the cursor to
    the stale pinned id and re-deliver snapshots the other consumer already sent."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_concurrent"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    keeper_path = f"/clickhouse/paimon_concurrent_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_CONCURRENT, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_CONCURRENT}"
    _drain_baseline(count_query, "1\n")

    # Snapshot 2 exists, so the parked reader below pins snapshot 2.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

    # The failpoint pauses once, so only this reader parks - the competing poll below
    # runs straight through.
    node.query(
        "SYSTEM ENABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock"
    )
    parked_result = {}
    parked = threading.Thread(
        target=lambda: parked_result.update(
            zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
        )
    )
    parked.start()

    zk = cluster.get_kazoo_client("zoo1")
    try:
        # Wait until the reader has actually reached the failpoint rather than guessing.
        # The warehouse name makes this match specific to this test, so it cannot be
        # satisfied by a line another test left in the shared server log.
        node.wait_for_log_line(
            f"Paimon incremental read of '.*{warehouse_name}.*' pinned snapshot_id=2",
            timeout=60,
        )
        assert parked.is_alive(), (
            f"the reader returned before the competing poll ran: {parked_result!r}"
        )

        # Snapshot 3 lands and another consumer drains 2..3 while the first reader is
        # parked with snapshot 2 pinned.
        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=11, rows_per_commit=10, commit_times=1)
        zk.set(f"{keeper_path}/committed_snapshot", b"3")

        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock"
        )
        parked.join(timeout=120)
        assert not parked.is_alive(), "the reader thread never finished"

        # Watermark 3 > pinned snapshot 2, but the warehouse head is also 3: nothing was
        # rewound, so this is simply no new data.
        assert not parked_result.get("err"), (
            f"a concurrent reader's progress was reported as a rewound warehouse: {parked_result!r}"
        )
        assert parked_result.get("out") == "0\n", (
            f"expected no new data, got {parked_result!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"3", (
            "the cursor was moved by a read that had nothing to do"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT paimon_incremental_read_pause_before_processing_lock"
        )
        zk.stop()
        parked.join(timeout=60)

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_CONCURRENT} SYNC;")


def test_paimon_incremental_read_expired_snapshot_is_skipped(started_cluster):
    """Snapshots Paimon expired must still be skipped, under every EARLIEST hint state.

    This is the other half of the "unreadable snapshot fails the read" rule: only ids
    below the warehouse's earliest snapshot may be skipped, so if resolving `earliest`
    stops working, a table that merely expired old snapshots would stall forever. The
    phases below re-run the same scan with the hint absent, valid, stale, and malformed."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_expired"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    snapshot_dir = f"{table_path}/snapshot"
    keeper_path = f"/clickhouse/paimon_expired_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_EXPIRED, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_EXPIRED}"
    _drain_baseline(count_query, "1\n")

    # Snapshots 2, 3 and 4, then delete ids 1..2 the way Paimon expiration does - it always
    # expires starting at the earliest id, so what it removes is a prefix. Snapshot 2 is now
    # below the earliest surviving id (3) and must be skipped; 3 and 4 must be delivered.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=3)
    _warehouse_shell(
        writer_container_id, f"rm -f {snapshot_dir}/snapshot-1 {snapshot_dir}/snapshot-2"
    )
    # A lower id in a subdirectory of `snapshot/` is not one of the table's snapshots and must not move earliest back.
    _warehouse_shell(
        writer_container_id, f"mkdir -p {snapshot_dir}/backup && printf garbage > {snapshot_dir}/backup/snapshot-1"
    )

    zk = cluster.get_kazoo_client("zoo1")
    try:
        # Each phase rewinds the cursor and re-runs the identical scan, so any difference in
        # outcome is attributable to how EARLIEST was resolved.
        for phase, hint_setup in (
            # No hint at all: earliest must come from listing the snapshot directory.
            ("hint absent", f"rm -f {snapshot_dir}/EARLIEST"),
            # A hint that agrees with the directory: the fast path.
            # printf, not echo: Paimon hint files hold the bare number, and the parser
            # rejects trailing bytes - the same way it already does for LATEST.
            ("hint valid", f"printf 3 > {snapshot_dir}/EARLIEST"),
            # A hint left behind pointing at an expired snapshot. Trusting it would put
            # earliest back at 1, which would make snapshot 2 look like a real error.
            ("hint stale", f"printf 1 > {snapshot_dir}/EARLIEST"),
            # A hint that cannot be parsed, e.g. partially written. It is only a shortcut, so
            # it must be ignored like a stale one rather than stall the stream.
            ("hint malformed", f"printf not-a-number > {snapshot_dir}/EARLIEST"),
        ):
            _warehouse_shell(writer_container_id, hint_setup)
            zk.set(f"{keeper_path}/committed_snapshot", b"1")

            out, error = node.query_and_get_answer_with_error(count_query)
            assert not error, f"[{phase}] an expired snapshot was treated as an error: {error!r}"
            assert out == "20\n", f"[{phase}] expected snapshots 3 and 4, got {out!r}"
            assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"4", (
                f"[{phase}] the watermark did not advance past the expired snapshot"
            )
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_EXPIRED} SYNC;")


def test_paimon_incremental_read_expired_prefix_is_skipped_in_one_step(started_cluster):
    """An expired prefix costs one resolution, not one per missing id.

    This is the shape the skip path exists for: a consumer that fell behind while Paimon
    expired everything it had not consumed yet. Resolving `earliest` per missing id would
    make the poll quadratic - a cursor at 1 with only ids 90000..100000 surviving would
    issue a failed read plus a directory listing ~90000 times, and `max_consume_snapshots`
    does not bound it because skipped ids never count towards the limit. Nothing below
    `earliest` exists, so the whole prefix must be settled at once.

    The prefix here is short enough to run quickly; what makes the test meaningful is the
    log assertion, since walking the prefix would emit one line per missing id."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_expired_prefix"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    snapshot_dir = f"{table_path}/snapshot"
    keeper_path = f"/clickhouse/paimon_expired_prefix_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_EXPIRED_PREFIX, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_EXPIRED_PREFIX}"
    # Leaves the cursor at snapshot 1.
    _drain_baseline(count_query, "1\n")

    # Snapshots 2..6, then expire the prefix 1..5 the way Paimon does. The cursor is at 1,
    # so ids 2, 3, 4 and 5 are all missing and only snapshot 6 survives to be delivered.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=5)
    _warehouse_shell(
        writer_container_id,
        f"rm -f {snapshot_dir}/snapshot-1 {snapshot_dir}/snapshot-2 {snapshot_dir}/snapshot-3 "
        f"{snapshot_dir}/snapshot-4 {snapshot_dir}/snapshot-5",
    )
    _warehouse_shell(writer_container_id, f"printf 6 > {snapshot_dir}/EARLIEST")

    skip_marker = "were expired by Paimon"
    skips_before = int(node.count_in_log(skip_marker))

    zk = cluster.get_kazoo_client("zoo1")
    try:
        out, error = node.query_and_get_answer_with_error(count_query)
        assert not error, f"the expired prefix was treated as an error: {error!r}"
        assert out == "10\n", f"expected only snapshot 6, got {out!r}"
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"6", (
            "the watermark did not advance past the expired prefix"
        )
    finally:
        zk.stop()

    # One line for the whole prefix. Walking it id by id would log four.
    skips_after = int(node.count_in_log(skip_marker))
    assert skips_after - skips_before == 1, (
        f"expected the prefix to be settled in one step, got {skips_after - skips_before} skips"
    )
    assert node.grep_in_log("Snapshot ids 2..5 were expired by Paimon"), (
        "the skip did not cover the whole expired prefix"
    )

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_EXPIRED_PREFIX} SYNC;")


def test_paimon_incremental_read_missing_snapshot_is_not_expiration(started_cluster):
    """A hole in the middle of the snapshot range is not expiration.

    Paimon only deletes snapshots from the ends of the id range, so the surviving ids are
    always contiguous. A snapshot that is missing while older ones are still present was
    therefore not expired - something else lost it. Treating every missing file as expired
    (which is what assuming "removed by compaction" amounts to) would drop it silently."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_hole"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    snapshot_file = f"{table_path}/snapshot/snapshot-3"
    # The backup is kept outside `snapshot/`, so that listing the snapshot directory never
    # sees it as a snapshot.
    snapshot_backup = f"{table_path}/snapshot-3.bak"
    keeper_path = f"/clickhouse/paimon_hole_{uuid.uuid4().hex}"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_HOLE, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_HOLE}"
    _drain_baseline(count_query, "1\n")

    # Snapshots 2, 3 and 4. Snapshot 1 stays, so earliest is 1 and the missing snapshot 3
    # sits above it - it cannot be explained by expiration.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=3)
    _warehouse_shell(writer_container_id, f"cp {snapshot_file} {snapshot_backup}")
    _warehouse_shell(writer_container_id, f"rm -f {snapshot_file}")

    zk = cluster.get_kazoo_client("zoo1")
    try:
        deadline = time.monotonic() + 60
        error = ""
        while time.monotonic() < deadline:
            error = node.query_and_get_answer_with_error(count_query)[1]
            if error:
                break
            time.sleep(0.5)

        assert error, "a missing snapshot above the earliest id was silently skipped"
        assert "snapshot 3" in error, (
            f"the error does not name the missing snapshot: {error!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"1", (
            "the watermark advanced past a snapshot that was not expired"
        )

        # Put it back: nothing was lost, all three snapshots are delivered.
        _warehouse_shell(writer_container_id, f"mv {snapshot_backup} {snapshot_file}")
        _wait_until_query_result(count_query, "30\n", database="default", retries=120)
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"4"
    finally:
        zk.stop()

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_HOLE} SYNC;")


def test_paimon_to_mergetree_via_refresh_mv(started_cluster):
    """
    Validate the end-to-end pipeline:
      Paimon (incremental read) -> Refreshable MV (APPEND) -> MergeTree

    The refreshable MV periodically selects from the Paimon source table
    (which returns only new data each time) and appends to a MergeTree
    destination table.

    Prerequisites:
      - The Paimon source table must have paimon_metadata_refresh_interval_sec
        enabled so that new snapshots are picked up automatically between
        MV refresh cycles.
    """
    MV_REFRESH_INTERVAL_SEC = 10
    SLEEP_AFTER_WRITE_SEC = MV_REFRESH_INTERVAL_SEC + 5

    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_mv"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{USER_FILES_PATH}/{warehouse_name}/test.db/test_table"

    _clean_warehouse(writer_container_id, warehouse_dir)

    # Warm-up commit: create initial Paimon snapshot so schema can be inferred.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)

    # Create Paimon source table with incremental read enabled.
    _create_clickhouse_table_for_paimon_incremental_read(CH_MV_PAIMON_TABLE, table_path)

    # Consume warm-up snapshot to establish incremental read baseline.
    _wait_until_query_result(
        f"SELECT count() FROM {CH_MV_PAIMON_TABLE}",
        "1\n",
        database="default",
    )
    _wait_until_query_result(
        f"SELECT count() FROM {CH_MV_PAIMON_TABLE}",
        "0\n",
        database="default",
    )

    # Create MergeTree destination table with same schema as Paimon table.
    node.query(f"DROP TABLE IF EXISTS {CH_MV_MERGETREE_TABLE} SYNC;")
    node.query(
        "CREATE TABLE {dest} AS {src} ENGINE = MergeTree() ORDER BY tuple()".format(
            dest=CH_MV_MERGETREE_TABLE, src=CH_MV_PAIMON_TABLE
        )
    )

    # Create refreshable MV in APPEND mode.
    node.query(f"DROP VIEW IF EXISTS {CH_MV_NAME} SYNC;")
    node.query(
        "CREATE MATERIALIZED VIEW {mv} "
        "REFRESH EVERY {interval} SECOND "
        "APPEND "
        "TO {dest} "
        "AS SELECT * FROM {src}".format(
            mv=CH_MV_NAME,
            interval=MV_REFRESH_INTERVAL_SEC,
            dest=CH_MV_MERGETREE_TABLE,
            src=CH_MV_PAIMON_TABLE,
        )
    )

    # --- First batch: write 10 rows to Paimon ---
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

    time.sleep(SLEEP_AFTER_WRITE_SEC)

    result = node.query(f"SELECT count() FROM {CH_MV_MERGETREE_TABLE}")
    assert result == "10\n", f"Expected 10 rows after first refresh, got {result}"

    # --- Second batch: write another 10 rows to Paimon ---
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=11, rows_per_commit=10, commit_times=1)

    time.sleep(SLEEP_AFTER_WRITE_SEC)

    # MergeTree should accumulate to 20 rows total (APPEND mode).
    result = node.query(f"SELECT count() FROM {CH_MV_MERGETREE_TABLE}")
    assert result == "20\n", f"Expected 20 rows after second refresh, got {result}"

    # Cleanup: stop MV first to prevent background refresh from blocking DDL.
    node.query(f"SYSTEM STOP VIEW {CH_MV_NAME};")
    node.query(f"DROP VIEW IF EXISTS {CH_MV_NAME} SYNC;")
    node.query(f"DROP TABLE IF EXISTS {CH_MV_MERGETREE_TABLE} SYNC;")
    node.query(f"DROP TABLE IF EXISTS {CH_MV_PAIMON_TABLE} SYNC;")


def test_paimon_incremental_read_activate_tolerates_reaped_is_active(started_cluster):
    """A read after a Keeper session loss reclaims the `is_active` marker its own
    previous session left behind, and must survive Keeper reaping that ephemeral
    concurrently: the marker is visible to the reclaim path's `tryGet` and already
    gone by its versioned `tryRemove`, which then reports ZNONODE. The marker here
    is fabricated because it reproduces exactly that observable state, whereas
    waiting for the real reap to land inside a two-round-trip window would make the
    test nondeterministic."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_activate_reclaim"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{USER_FILES_PATH}/{warehouse_name}/test.db/test_table"
    # Unique per run: committed_snapshot persists in Keeper, so a rerun against
    # the same cluster must not inherit an earlier run's watermark.
    keeper_path = f"/clickhouse/paimon_activate_reclaim_{uuid.uuid4().hex}"
    is_active_path = f"{keeper_path}/replicas/r1/is_active"
    failpoint = "paimon_incremental_read_pause_before_is_active_remove"

    _clean_warehouse(writer_container_id, warehouse_dir)

    # Warm-up commit (snapshot 1), consumed to establish the baseline.
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    _create_clickhouse_table_for_paimon_incremental_read(
        CH_TABLE_NAME_ACTIVATE_RECLAIM, table_path, keeper_path=keeper_path
    )
    count_query = f"SELECT count() FROM {CH_TABLE_NAME_ACTIVATE_RECLAIM}"
    _wait_until_query_result(count_query, "1\n", database="default")
    _wait_until_query_result(count_query, "0\n", database="default")

    zk = cluster.get_kazoo_client("zoo1")
    reader = None
    reader_result = {}
    try:
        # Read the server's own marker instead of hardcoding its payload format.
        identifier = zk.get(is_active_path)[0]

        # Snapshot 2: the batch the post-reconnect read must deliver.
        _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=1)

        session_query = (
            "SELECT client_id FROM system.zookeeper_connection WHERE name = 'default'"
        )
        old_session = node.query(session_query)
        # Finalizes the shared session, so the Keeper handle latched in
        # PaimonStreamState stays expired and the next read takes the
        # needsNewKeeper() branch that calls activate().
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        assert node.query(session_query) != old_session, (
            f"the Keeper session was not replaced (still {old_session!r})"
        )

        deadline = time.monotonic() + 60
        while zk.exists(is_active_path) is not None:
            assert time.monotonic() < deadline, "the old session's is_active was never reaped"
            time.sleep(0.5)

        # Persistent, not ephemeral: activate() never inspects stat.ephemeralOwner,
        # so persistence is invisible to the code under test while keeping a second
        # Keeper session out of the test's failure modes.
        zk.create(is_active_path, identifier)

        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        reader = threading.Thread(
            target=lambda: reader_result.update(
                zip(("out", "err"), node.query_and_get_answer_with_error(count_query))
            )
        )
        reader.start()

        # Returns only once a thread has parked at the failpoint. Since the
        # failpoint sits inside the identifier-matched branch, that proves the read
        # entered the reclaim path with a marker it recognises as its own.
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE", timeout=60)
        assert reader.is_alive(), (
            f"the reader returned before parking at the failpoint: {reader_result!r}"
        )

        # The reap lands inside the read's tryGet/tryRemove window.
        zk.delete(is_active_path)
        node.query(f"SYSTEM NOTIFY FAILPOINT {failpoint}")

        reader.join(timeout=120)
        assert not reader.is_alive(), "the reader thread never finished"
        assert not reader_result.get("err"), f"the read failed: {reader_result!r}"
        # Not just "did not throw": the pending snapshot must still be delivered.
        assert reader_result.get("out") == "10\n", (
            f"the pending snapshot was not delivered: {reader_result!r}"
        )
        assert zk.get(f"{keeper_path}/committed_snapshot")[0] == b"2"
        _wait_until_query_result(count_query, "0\n", database="default")
    finally:
        # The failpoint is process-global: an early failure must leave neither it
        # armed nor the reader thread parked on it.
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        zk.stop()
        if reader is not None:
            reader.join(timeout=60)
        node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_ACTIVATE_RECLAIM} SYNC;")


def test_paimon_non_incremental_read_follows_a_rewound_head(started_cluster):
    """Rollback leaves the manifest and data files in place, so the writer hands out snapshot
    ids 2 and 3 a second time for different manifests. Both heads hold 21 rows, so the check
    is on max(f_int) rather than count()."""
    writer_container_id = cluster.get_instance_docker_id("paimon-incremental-writer")

    warehouse_name = "warehouse_non_incremental_rewind"
    warehouse_uri = f"file://{USER_FILES_PATH}/{warehouse_name}/"
    warehouse_dir = f"{USER_FILES_PATH}/{warehouse_name}"
    table_path = f"{warehouse_dir}/test.db/test_table"
    backup_path = f"/tmp/{warehouse_name}_snapshot_backup"

    _clean_warehouse(writer_container_id, warehouse_dir)
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=0, rows_per_commit=1, commit_times=1)
    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_NON_INCREMENTAL_REWIND} SYNC;")
    # A background refresh landing between the rollback and the recommit would publish the
    # rewound head, and the reused ids would no longer match the cached ones. Reads refresh
    # on every query regardless of this interval.
    node.query(
        f"CREATE TABLE {CH_TABLE_NAME_NON_INCREMENTAL_REWIND} "
        f"ENGINE = PaimonLocal('{table_path}') "
        "SETTINGS paimon_metadata_refresh_interval_sec = 3600",
        settings={"enable_paimon_storage_engine": 1},
    )

    max_id_query = f"SELECT max(f_int) FROM {CH_TABLE_NAME_NON_INCREMENTAL_REWIND}"

    _wait_until_query_result(max_id_query, "0\n", database="default")

    _warehouse_shell(writer_container_id, f"rm -rf {backup_path} && cp -a {table_path}/snapshot {backup_path}")
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=1, rows_per_commit=10, commit_times=2)
    _wait_until_query_result(max_id_query, "20\n", database="default")

    # What Paimon's rollback_to does: drop the snapshot files above the target and move LATEST
    # back. The manifests and data files of snapshots 2 and 3 stay on disk.
    _warehouse_shell(
        writer_container_id,
        f"rm -rf {table_path}/snapshot && cp -a {backup_path} {table_path}/snapshot",
    )
    _run_writer(writer_container_id, warehouse_uri=warehouse_uri, start_id=100, rows_per_commit=10, commit_times=2)

    _wait_until_query_result(max_id_query, "119\n", database="default")

    node.query(f"DROP TABLE IF EXISTS {CH_TABLE_NAME_NON_INCREMENTAL_REWIND} SYNC;")
