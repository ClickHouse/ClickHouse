import threading
import time
import uuid
from dataclasses import dataclass

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry


@dataclass(frozen=True)
class CanaryProcess:
    pid: int
    start: str

cluster = ClickHouseCluster(__file__)

# Canary enabled
node_enabled = cluster.add_instance(
    "enabled",
    main_configs=["configs/enabled.xml"],
    stay_alive=True,
)

# Canary enabled but relaunch disabled
node_no_relaunch = cluster.add_instance(
    "no_relaunch",
    main_configs=["configs/no_relaunch.xml"],
    stay_alive=True,
)

# Two "disabled" variants
node_explicit_off = cluster.add_instance(
    "explicit_off",
    main_configs=["configs/enable_off.xml"],
)
node_default = cluster.add_instance("default")


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown(ignore_fatal=True)


def find_canary(node):
    output = node.exec_in_container(
        ["pgrep", "-f", "oom-canary"],
        nothrow=True,
    ).split()
    if not output:
        return None
    pid = int(output[0])
    start = node.exec_in_container(
        ["ps", "-o", "lstart=", "-p", str(pid)], nothrow=True
    ).strip()
    if not start:
        return None
    return CanaryProcess(pid=pid, start=start)


def wait_for_relaunch(node, before, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        c = find_canary(node)
        if c is not None and c != before:
            return c
        time.sleep(0.05)
    raise AssertionError(f"no relaunch within {timeout}s")


def crash_log_oom_count(node):
    node.query("SYSTEM FLUSH LOGS crash_log")
    return int(
        node.query(
            "SELECT count() FROM system.crash_log "
            "WHERE signal = 9 AND signal_description LIKE '%OOM Canary%'"
        ).strip()
    )


def test_failpoint_confirmed_oom():
    node = node_enabled
    crash_log_oom_count_before = crash_log_oom_count(node)
    canary = find_canary(node)
    assert canary is not None


    slow_query_id = str(uuid.uuid4())
    slow_query_error = None

    def slow_query():
        nonlocal slow_query_error
        slow_query_error = node.query_and_get_error(
            "SELECT sleepEachRow(3) FROM numbers(20) SETTINGS max_block_size = 1",
            query_id=slow_query_id,
        )

    slow_query_thread = threading.Thread(target=slow_query)
    slow_query_thread.start()

    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.processes WHERE query_id = '{slow_query_id}'",
        "1",
    )

    node.query("SYSTEM ENABLE FAILPOINT oom_canary_force_oom_evidence")
    node.exec_in_container(["kill", "-9", str(canary.pid)])
    wait_for_relaunch(node, canary)
    assert crash_log_oom_count(node) > crash_log_oom_count_before

    # The merge-cancellation step of the OOM response: a cancelled merge is
    # rescheduled by the background executor, so there is no stable end state
    # to assert on; instead check that the response reached MergeList::cancelCurrent.
    node.wait_for_log_line("Cancelled currently running merges")

    slow_query_thread.join(timeout=10)
    assert slow_query_error is not None and "QUERY_WAS_CANCELLED" in str(slow_query_error), slow_query_error


def test_cancel_mutation_and_drop_table_during_cancel_hook():
    node = node_enabled
    table = "t_oom_canary_mutation_lifetime"
    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(
        f"CREATE TABLE {table} (id UInt64, value UInt64) "
        "ENGINE = MergeTree ORDER BY id"
    )
    node.query(
        f"INSERT INTO {table} SELECT number, number FROM numbers(100000)"
    )

    # Pause the mutation right after it publishes its cancellation hook.
    node.query(
        "SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_after_pipeline_cancel_hook"
    )
    node.query(
        f"ALTER TABLE {table} DELETE WHERE id > 50000 "
        "SETTINGS mutations_sync = 0"
    )
    assert_eq_with_retry(
        node,
        "SELECT paused FROM system.fail_points "
        "WHERE name = 'mt_mutate_task_pause_after_pipeline_cancel_hook'",
        "1",
    )

    # Pause the OOM canary's cancellation hook. The canary calls
    # MergeList::cancelCurrent() without holding the storage, so the table can be
    # dropped while the hook is still in flight.
    node.query(
        "SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_in_pipeline_cancel_hook"
    )
    canary = find_canary(node)
    assert canary is not None
    node.query("SYSTEM ENABLE FAILPOINT oom_canary_force_oom_evidence")
    node.exec_in_container(["kill", "-9", str(canary.pid)])

    # killAllQueries() runs before cancelCurrent(), so polling queries may be
    # cancelled while the OOM response is in progress; retry until the canary
    # thread is paused inside the cancellation hook.
    paused = "0"
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            paused = node.query(
                "SELECT paused FROM system.fail_points "
                "WHERE name = 'mt_mutate_task_pause_in_pipeline_cancel_hook'"
            ).strip()
            if paused == "1":
                break
        except Exception:
            pass
        time.sleep(0.1)
    assert paused == "1", "OOM canary thread did not pause inside the cancellation hook"

    # Let the mutation observe cancellation and destroy its task while the
    # cancellation hook is still paused.
    node.query(
        "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_after_pipeline_cancel_hook"
    )
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.merges WHERE table = '{table}'",
        "0",
    )

    # Drop the table while the cancellation hook is paused. With the hook
    # retaining the mutation context, resuming it below would run the
    # temporary-directory guard callback against the freed table.
    node.query(f"DROP TABLE {table} SYNC")

    # Resuming the hook must not touch the freed mutation context/table, and the
    # server must stay alive.
    node.query(
        "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_in_pipeline_cancel_hook"
    )
    wait_for_relaunch(node, canary)
    assert node.query("SELECT 1").strip() == "1"


def test_manual_sigkill_no_evidence():
    node = node_enabled
    crash_log_oom_count_before = crash_log_oom_count(node)
    canary = find_canary(node)
    assert canary is not None

    node.exec_in_container(["kill", "-9", str(canary.pid)])
    wait_for_relaunch(node, canary)

    assert crash_log_oom_count(node) == crash_log_oom_count_before


def test_relaunch_false_stops_after_one_kill():
    node = node_no_relaunch
    canary = find_canary(node)
    assert canary is not None

    node.query("SYSTEM ENABLE FAILPOINT oom_canary_force_oom_evidence")
    node.exec_in_container(["kill", "-9", str(canary.pid)])
    node.wait_for_log_line("OOM canary monitor thread exiting")
    assert find_canary(node) is None


@pytest.mark.parametrize(
    "node",
    [node_explicit_off, node_default],
    ids=["explicit_off", "default"],
)
def test_canary_disabled_variants(node):
    assert node.contains_in_log("OOM canary is disabled")
    assert find_canary(node) is None
