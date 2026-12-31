"""
Tests for the admission queue in ProcessList.

When max_concurrent_queries is reached, incoming queries wait in a FIFO
admission queue (per-waiter CV with notify_one — no thundering herd). These tests verify:

1. All queued queries are eventually admitted
2. replace_running_query works correctly after passing through the admission queue
3. Queue slot is not leaked when a queued query times out
4. Client disconnect while waiting in queue is detected, and queue length metric is accurate
5. QueryAdmissionQueueWaitMicroseconds is recorded per-query and globally,
   including for waiters that time out
6. `SYSTEM RELOAD CONFIG` bypasses admission, so the limit can be raised while
   it is saturated
"""

import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
from multiprocessing.dummy import Pool

import pytest
import requests

import grpc

from helpers import ci_logs_export
from helpers.client import Client
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

script_dir = os.path.dirname(os.path.realpath(__file__))
grpc_protocol_pb2_dir = os.path.join(script_dir, "grpc_protocol_pb2")
if grpc_protocol_pb2_dir not in sys.path:
    sys.path.append(grpc_protocol_pb2_dir)
import clickhouse_grpc_pb2  # Execute grpc_protocol_pb2/generate.py to generate these modules.
import clickhouse_grpc_pb2_grpc

GRPC_PORT = 9100

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/server.xml"],
    # `test_shutdown_cancels_queued_queries` stops and restarts the server.
    stay_alive=True,
    # Bug in TSAN reproduces with gRPC https://github.com/grpc/grpc/issues/29550#issuecomment-1188085387
    env_variables={
        "TSAN_OPTIONS": "report_atomic_races=0 " + os.getenv("TSAN_OPTIONS", default="")
    },
)

# The admission queue is opt-in, so the disconnect-aware `replace_running_query`
# wait must work with it turned off as well (see
# `test_client_disconnect_while_replacing_query_without_admission_queue`).
node_without_admission_queue = cluster.add_instance(
    "node_without_admission_queue",
    main_configs=["configs/no_admission_queue.xml"],
)

# A node whose in-loop liveness poll is far too slow to notice a disconnect on its
# own, so that `test_client_disconnect_at_secondary_limit_wakeup` can only be
# satisfied by the liveness recheck performed when the wait ends.
node_slow_liveness_poll = cluster.add_instance(
    "node_slow_liveness_poll",
    main_configs=["configs/slow_liveness_poll.xml"],
)

# `worker_coordinator` dispatches the fragments of `make_distributed_plan` queries to
# `stateless_worker`, which has a single query slot and the admission queue enabled
# (see `test_stateless_task_cancel_while_waiting_in_queue`).
worker_coordinator = cluster.add_instance(
    "worker_coordinator",
    main_configs=["configs/stateless_worker.xml"],
)
stateless_worker = cluster.add_instance(
    "stateless_worker",
    main_configs=["configs/stateless_worker.xml", "configs/stateless_worker_admission_queue.xml"],
)

# main_configs are mounted under /etc/clickhouse-server/config.d/.
SERVER_CONFIG_PATH = "/etc/clickhouse-server/config.d/server.xml"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_prometheus_metric(node, metric_name, timeout=5):
    """Read a CurrentMetric value from the Prometheus /metrics endpoint.

    This bypasses the query pipeline entirely, so it works even when all
    query execution slots are occupied.
    """
    resp = requests.get(
        f"http://{node.ip_address}:9363/metrics",
        timeout=timeout,
    )
    resp.raise_for_status()
    # Prometheus format: ClickHouseMetrics_<name> <value>
    pattern = rf"^ClickHouseMetrics_{metric_name}\s+(\d+)"
    for line in resp.text.splitlines():
        m = re.match(pattern, line)
        if m:
            return int(m.group(1))
    raise ValueError(f"Metric ClickHouseMetrics_{metric_name} not found in Prometheus output")


def wait_for_query_start(node, query_id, timeout=30):
    """Wait until a query appears in system.processes."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'"
        ).strip()
        if result == "1":
            return
        time.sleep(0.1)
    raise RuntimeError(f"Query {query_id} did not appear in system.processes within {timeout}s")


def wait_for_query_finish(node, query_id, timeout=60):
    """Wait until a query disappears from system.processes."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'"
        ).strip()
        if result == "0":
            return
        time.sleep(0.2)
    raise RuntimeError(f"Query {query_id} still running after {timeout}s")


def wait_for_query_cancelled(node, query_id, timeout=30):
    """Wait until a running query is marked as cancelled in `system.processes`,
    or has already left the process list.

    A replacement query sets `is_killed` on its victim before it parks on
    `query_finished`, so observing `is_cancelled = 1` on the still-running
    victim proves the replacement has reached that wait. The cancelled victim
    can exit within a second (`sleep` checks cancellation at 1-second chunk
    boundaries), while each poll here goes through `docker exec` and takes a
    substantial fraction of a second — so the `is_cancelled = 1` window is
    easy to miss entirely. A victim that has disappeared is an equally valid
    signal: the long-running victim only leaves the process list early because
    the replacement cancelled it.
    """
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = node.query(
            f"SELECT is_cancelled FROM system.processes WHERE query_id = '{query_id}'"
        ).strip()
        if result == "1" or result == "":
            return
        time.sleep(0.05)
    raise RuntimeError(f"Query {query_id} was not cancelled within {timeout}s")


def wait_for_queue_length(node, expected, timeout=30):
    """Poll the Prometheus QueryAdmissionQueueLength metric until it equals `expected`.

    Uses the Prometheus endpoint so it works even when all query slots are busy.
    """
    start = time.monotonic()
    last = None
    while time.monotonic() - start < timeout:
        last = get_prometheus_metric(node, "QueryAdmissionQueueLength")
        if last == expected:
            return
        time.sleep(0.1)
    raise RuntimeError(
        f"Admission queue length did not reach {expected} within {timeout}s (last={last})"
    )


# How long the tests wait for a disconnected waiter to leave the admission queue.
# Far above the 500 ms liveness poll, but well below the 30 s lifetime of the blockers
# and the waiter's `queue_max_wait_ms`, so that natural admission or a timeout cannot
# be mistaken for the cancellation.
DISCONNECT_DETECTION_TIMEOUT = 10


def wait_for_concurrency_limit_waiting(node, expected, timeout=30):
    """Poll the Prometheus `QueryConcurrencyLimitWaiting` metric (queries waiting for a concurrency
    limit other than the admission queue) until it equals `expected`."""
    start = time.monotonic()
    last = None
    while time.monotonic() - start < timeout:
        last = get_prometheus_metric(node, "QueryConcurrencyLimitWaiting")
        if last == expected:
            return
        time.sleep(0.1)
    raise RuntimeError(
        f"QueryConcurrencyLimitWaiting did not reach {expected} within {timeout}s (last={last})"
    )


def set_max_concurrent_queries(node, value):
    """Change `max_concurrent_queries` in the config file at runtime.

    The change is applied by the background `ConfigReloader` thread (see
    `config_reload_interval_ms` in the test config), which calls
    `ProcessList::setMaxSize`. Most tests here let the background reloader apply the
    change instead of issuing `SYSTEM RELOAD CONFIG`, so that they exercise the
    reloader path; `SYSTEM RELOAD CONFIG` itself bypasses admission and works while
    the limit is saturated (see `test_reload_config_bypasses_admission_queue`).
    """
    node.replace_in_config(
        SERVER_CONFIG_PATH,
        "<max_concurrent_queries>[0-9]*</max_concurrent_queries>",
        f"<max_concurrent_queries>{value}</max_concurrent_queries>",
    )


def wait_for_max_concurrent_queries(node, expected, timeout=30):
    """Wait until the background reloader has applied max_concurrent_queries=expected.

    Issues a plain SELECT against system.server_settings, so it must only be
    called when query slots are free (otherwise it would queue in admission).
    """
    start = time.monotonic()
    last = None
    while time.monotonic() - start < timeout:
        last = node.query(
            "SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'"
        ).strip()
        if last == str(expected):
            return
        time.sleep(0.1)
    raise RuntimeError(
        f"max_concurrent_queries did not become {expected} within {timeout}s (last={last})"
    )


def test_all_queued_queries_admitted(started_cluster):
    """
    Verify that all queued queries are eventually admitted.

    Strategy:
    1. Saturate both slots with blocker queries
    2. Submit 4 queries — they enter the admission queue
    3. Kill blockers to release slots
    4. All 4 queries should complete (appear in query_log with QueryFinish)
    """
    prefix = uuid.uuid4().hex[:8]

    blocker_ids = [f"blocker_{prefix}_{i}" for i in range(2)]
    waiter_ids = [f"waiter_{prefix}_{i}" for i in range(4)]

    pool = Pool(10)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # Submit 4 queries — they enter the admission queue.
    def run_waiter(qid):
        node.query(
            "SELECT 1 FORMAT Null",
            settings={"queue_max_wait_ms": 60000},
            query_id=qid,
        )

    for qid in waiter_ids:
        pool.apply_async(run_waiter, (qid,))

    # Wait until all waiters have entered the queue
    wait_for_queue_length(node, len(waiter_ids))

    # Kill blockers to release slots — waiters drain
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    # Flush query_log and verify all queries completed
    node.query("SYSTEM FLUSH LOGS")

    id_list = ", ".join(f"'{qid}'" for qid in waiter_ids)
    result = node.query(
        f"""
        SELECT count()
        FROM system.query_log
        WHERE query_id IN ({id_list})
          AND type = 'QueryFinish'
        """
    ).strip()

    assert int(result) == len(waiter_ids), (
        f"Expected all {len(waiter_ids)} queries to finish, got {result}"
    )


def test_replace_running_query_with_admission_queue(started_cluster):
    """
    Test that replace_running_query works correctly when the replacement query
    has to pass through the admission queue first.

    1. Saturate both slots: one "blocker" + one "victim" (with a known query_id)
    2. Submit a replacement query with the same query_id as the victim and
       replace_running_query=1. This query enters the admission queue.
    3. Kill the blocker to free a slot.
    4. The replacement should get admitted, then cancel the victim, then run.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_id = f"replace_blocker_{prefix}"
    victim_id = f"replace_victim_{prefix}"

    pool = Pool(4)

    # Start blocker (long sleep, will be killed)
    def run_blocker():
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=blocker_id,
        )

    # Start victim (long sleep, will be replaced)
    def run_victim():
        try:
            node.query(
                "SELECT sleep(30) FORMAT Null",
                settings={
                    "function_sleep_max_microseconds_per_block": 0,
                    "queue_max_wait_ms": 60000,
                },
                query_id=victim_id,
            )
        except Exception:
            pass  # Expected: victim gets killed

    pool.apply_async(run_blocker)
    pool.apply_async(run_victim)

    wait_for_query_start(node, blocker_id)
    wait_for_query_start(node, victim_id)

    # Both slots saturated. Submit replacement with same query_id as victim.
    # It will enter the admission queue.
    replacement_result = [None]

    def run_replacement():
        try:
            result = node.query(
                "SELECT 'replaced'",
                settings={
                    "replace_running_query": 1,
                    "replace_running_query_max_wait_ms": 30000,
                    "queue_max_wait_ms": 30000,
                },
                query_id=victim_id,
            )
            replacement_result[0] = result.strip()
        except Exception as e:
            replacement_result[0] = f"ERROR: {e}"

    pool.apply_async(run_replacement)

    # Wait until the replacement has reached the server: the `replace_running_query` stage runs
    # before the admission queue and cancels the victim, whose slot the replacement then takes,
    # so the replacement may never be observable in the admission queue.
    wait_for_query_cancelled(node, victim_id)

    # Kill the blocker to free a slot — this should admit the replacement
    node.query(f"KILL QUERY WHERE query_id = '{blocker_id}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    assert replacement_result[0] == "replaced", (
        f"Replacement query failed: {replacement_result[0]}"
    )


def test_two_replacements_of_the_same_victim(started_cluster):
    """
    Two concurrent `replace_running_query` queries sharing one victim's `query_id` must not both
    register.

    The `replace_running_query` wait happens before a query takes an admission slot, and the
    admission wait releases the `ProcessList` mutex. So both replacements can observe the victim
    gone, both leave the replacement stage, and both queue for admission. If the second one is
    admitted while the first is still running, it must be rejected with
    `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING` instead of silently failing to register and later
    terminating the server in `~ProcessListEntry`.

    With `max_concurrent_queries = 2`:

    1. A blocker and the victim occupy both slots.
    2. An unrelated query queues for admission, so that when the victim leaves, its slot is handed
       to that query and the limit stays saturated.
    3. Both replacements arrive, cancel the victim, and — once it is gone — queue for admission.
    4. Killing the queued unrelated query admits the first replacement, which registers the shared
       `query_id` and keeps running.
    5. Killing the blocker admits the second replacement, which now finds the `query_id` taken.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_id = f"dup_blocker_{prefix}"
    queued_id = f"dup_queued_{prefix}"
    victim_id = f"dup_victim_{prefix}"

    long_query_settings = {
        "function_sleep_max_microseconds_per_block": 0,
        "queue_max_wait_ms": 60000,
    }

    pool = Pool(4)

    def run_and_swallow(query_id, settings):
        def run():
            try:
                node.query(
                    "SELECT sleep(30) FORMAT Null",
                    settings=settings,
                    query_id=query_id,
                )
            except Exception:
                pass  # Expected: the query is killed or replaced.

        return run

    pool.apply_async(run_and_swallow(blocker_id, long_query_settings))
    pool.apply_async(run_and_swallow(victim_id, long_query_settings))

    wait_for_query_start(node, blocker_id)
    wait_for_query_start(node, victim_id)

    # Both slots are busy: this one waits in the admission queue and will inherit the victim's slot.
    pool.apply_async(run_and_swallow(queued_id, long_query_settings))
    wait_for_queue_length(node, 1)

    replacement_results = [None, None]

    def run_replacement(index):
        def run():
            try:
                node.query(
                    "SELECT sleep(30) FORMAT Null",
                    settings={
                        "function_sleep_max_microseconds_per_block": 0,
                        "replace_running_query": 1,
                        "replace_running_query_max_wait_ms": 60000,
                        "queue_max_wait_ms": 60000,
                    },
                    query_id=victim_id,
                )
                replacement_results[index] = "OK"
            except Exception as e:
                replacement_results[index] = str(e)

        return run

    pool.apply_async(run_replacement(0))
    pool.apply_async(run_replacement(1))

    # The victim is cancelled by the replacements; its slot goes to the queued query (FIFO), so both
    # replacements have to queue as well.
    wait_for_queue_length(node, 2)

    # Free one slot: the first replacement is admitted and registers the shared query_id.
    node.query(f"KILL QUERY WHERE query_id = '{queued_id}' SYNC SETTINGS kill_throw_if_noop = false")
    wait_for_query_start(node, victim_id)

    # Free another slot: the second replacement is admitted while the first one still runs.
    node.query(f"KILL QUERY WHERE query_id = '{blocker_id}' SYNC SETTINGS kill_throw_if_noop = false")

    rejected = None
    start = time.monotonic()
    while time.monotonic() - start < 60:
        rejected = [r for r in replacement_results if r and "QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING" in r]
        if rejected:
            break
        time.sleep(0.1)

    # Whichever replacement won the race is still sleeping; stop it so the pool can be joined.
    node.query(f"KILL QUERY WHERE query_id = '{victim_id}' SYNC SETTINGS kill_throw_if_noop = false")
    pool.close()
    pool.join()

    assert rejected, (
        f"Expected one replacement to be rejected as a duplicate, got: {replacement_results}"
    )
    assert len(rejected) == 1, (
        f"Expected exactly one replacement to be rejected, got: {replacement_results}"
    )

    # The server must still be alive and the query_id free again.
    assert node.query("SELECT 1").strip() == "1"


def test_no_slot_leak_on_timeout(started_cluster):
    """
    Verify that when a queued query times out, its slot is not leaked:
    subsequent queries should still be able to run.

    1. Saturate both slots
    2. Submit a query with short timeout — it times out
    3. Kill blockers
    4. Hold one slot with a new blocker: a query with a bounded admission wait must still
       start on the other slot (no leaked slot)
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"leak_blocker_{prefix}_{i}" for i in range(2)]

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # This query should timeout in the queue
    error = node.query_and_get_error(
        "SELECT 1",
        settings={"queue_max_wait_ms": 200},
    )
    assert "TOO_MANY_SIMULTANEOUS_QUERIES" in error

    # Kill blockers to free slots
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    # Both slots must be free now. Occupy one of them, so that the query below needs the other one:
    # with a leaked slot, it would time out in the queue instead.
    check_blocker_id = f"leak_check_blocker_{prefix}"
    pool.apply_async(run_blocker, (check_blocker_id,))
    try:
        wait_for_query_start(node, check_blocker_id)
        result = node.query("SELECT 'no_leak'", settings={"queue_max_wait_ms": 5000}).strip()
        assert result == "no_leak", f"Expected 'no_leak', got '{result}'"
    finally:
        node.query(f"KILL QUERY WHERE query_id = '{check_blocker_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()


def assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_query_id):
    """Check that a waiter whose client disconnected left the admission queue because
    it was cancelled, not because a blocker finished and admitted it.

    The queue must drain within `DISCONNECT_DETECTION_TIMEOUT`, which is well below
    both the blockers' lifetime (`sleep(30)`) and the waiter's `queue_max_wait_ms`
    (30 s), and the blockers must still hold both slots when it does. The waiter's
    dedicated query ID must never produce a `QueryStart` row in `system.query_log`.
    Must be called while the blockers are still running; `system.processes` queries
    bypass the admission limit.
    """
    wait_for_queue_length(node, 0, timeout=DISCONNECT_DETECTION_TIMEOUT)

    blocker_list = ", ".join(f"'{qid}'" for qid in blocker_ids)
    running = node.query(
        f"SELECT count() FROM system.processes WHERE query_id IN ({blocker_list})"
    ).strip()
    assert running == str(len(blocker_ids)), (
        f"blockers finished before the queue drained (running={running}), "
        "so the waiter may have been admitted instead of cancelled"
    )


def assert_query_never_started(node, query_id):
    """Must be called after the slots are free again: `system.query_log` is not exempt
    from the admission limit."""
    node.query("SYSTEM FLUSH LOGS query_log")
    started = node.query(
        f"SELECT count() FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryStart'"
    ).strip()
    assert started == "0", f"abandoned waiter {query_id} was admitted and started"


def test_client_disconnect_while_waiting_in_queue(started_cluster):
    """
    Verify that the server detects a client disconnect while the query is
    waiting in the admission queue and removes the waiter.

    Strategy:
    1. Saturate both slots with blocker queries
    2. Open a raw TCP socket to the HTTP port, send a query that will enter
       the admission queue, then immediately close the socket (RST)
    3. The server's periodic alive check (queue_alive_check_interval_ms=500)
       should detect the broken connection and cancel the waiter
    4. Verify the queue metric goes back to 0
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"disconnect_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"disconnect_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # Open a raw TCP connection to the HTTP port and send a query that will
    # queue up, then close the connection abruptly.
    params = urllib.parse.urlencode({
        "query": "SELECT 1",
        "query_id": waiter_id,
        "queue_max_wait_ms": "30000",
    })
    http_request = (
        f"GET /?{params} HTTP/1.1\r\n"
        f"Host: {node.ip_address}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    )

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5)
    sock.connect((node.ip_address, 8123))
    sock.sendall(http_request.encode())

    # Wait until the query is actually in the queue.
    # `wait_for_queue_length` uses the Prometheus endpoint to avoid consuming a query slot.
    wait_for_queue_length(node, 1)

    # Abruptly close the connection — send RST
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b'\x01\x00\x00\x00\x00\x00\x00\x00')
    sock.close()

    # The alive check (interval=500ms) must detect the disconnect and empty the queue
    # while the blockers still hold both slots.
    assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_id)

    # Clean up: kill blockers
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    assert_query_never_started(node, waiter_id)


def test_prometheus_client_disconnect_while_waiting_in_queue(started_cluster):
    """
    The Prometheus HTTP handlers (PromQL query, remote read, remote write) build
    their own query context in `PrometheusRequestHandler::ImplWithContext::makeContext`
    instead of going through `HTTPHandler`, so they must install the client-liveness
    callback themselves. Without it, a `/prometheus/*` client that disconnects while
    its query waits in the admission queue keeps its place until `queue_max_wait_ms`.

    Same strategy as `test_client_disconnect_while_waiting_in_queue`, but the queued
    request is a PromQL query on the Prometheus port. Unknown URL parameters of that
    handler are applied as settings, so `queue_max_wait_ms` makes the difference
    observable: with the callback the waiter is gone within the 500 ms liveness poll,
    without it the queue stays non-empty for 30 s, until the blockers finish and
    admit it, which `assert_abandoned_waiter_was_cancelled` distinguishes.
    """
    node.query(
        "CREATE TABLE IF NOT EXISTS default.prometheus_time_series ENGINE = TimeSeries",
        settings={"allow_experimental_time_series_table": 1},
    )

    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"prom_disconnect_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"prom_disconnect_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    try:
        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))

        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        params = urllib.parse.urlencode({
            "query": "up",
            "queue_max_wait_ms": "30000",
        })
        # The query ID goes in the header: this handler applies URL parameters as settings.
        http_request = (
            f"GET /api/v1/query?{params} HTTP/1.1\r\n"
            f"Host: {node.ip_address}\r\n"
            f"X-ClickHouse-Query-Id: {waiter_id}\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        )

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        sock.connect((node.ip_address, 9363))
        sock.sendall(http_request.encode())

        # Wait until the server has translated the PromQL query and it has entered the queue.
        wait_for_queue_length(node, 1)

        # Abruptly close the connection — send RST.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b'\x01\x00\x00\x00\x00\x00\x00\x00')
        sock.close()

        # The alive check (interval=500ms) must detect the disconnect and empty the queue
        # while the blockers still hold both slots.
        assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_id)
    finally:
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        pool.close()
        pool.join()

    assert_query_never_started(node, waiter_id)


def test_grpc_client_cancel_while_waiting_in_queue(started_cluster):
    """
    A gRPC client that cancels its call (or goes away) while the query waits in the
    admission queue must lose its place in the queue, like HTTP and native clients do.

    The server learns about that through `grpc::ServerContext::AsyncNotifyWhenDone`:
    a call reported as done before the server sent its final status was cancelled by
    the client. Before that, the liveness callback only looked at the `cancel` field of
    a later `QueryInfo`, which a unary `ExecuteQuery` call can never send, so the waiter
    stayed queued for the whole `queue_max_wait_ms` (30 s here) and then ran its query.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"grpc_cancel_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"grpc_cancel_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    channel = grpc.insecure_channel(f"{node.ip_address}:{GRPC_PORT}")
    try:
        grpc.channel_ready_future(channel).result(timeout=10)
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)

        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))

        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        query_info = clickhouse_grpc_pb2.QueryInfo(
            query="SELECT 1",
            query_id=waiter_id,
            settings={"queue_max_wait_ms": "30000"},
        )
        call = stub.ExecuteQuery.future(query_info)

        wait_for_queue_length(node, 1)

        # Cancels only this call (`RST_STREAM`); the channel itself stays connected.
        call.cancel()

        # The alive check (interval=500ms) must detect the cancellation and empty the queue.
        wait_for_queue_length(node, 0)
    finally:
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        pool.close()
        pool.join()
        channel.close()

    # The cancelled waiter must not have been admitted once the blockers were gone.
    node.query("SYSTEM FLUSH LOGS query_log")
    started = node.query(
        f"SELECT count() FROM system.query_log WHERE query_id = '{waiter_id}' AND type = 'QueryStart'"
    ).strip()
    assert started == "0", f"The cancelled gRPC waiter was admitted, QueryStart count: {started}"


def test_grpc_streaming_cancel_after_input_data_while_waiting_in_queue(started_cluster):
    """
    A streaming gRPC call can cancel its query in-band, with a later `QueryInfo` that sets
    the `cancel` field. While the query waits in the admission queue, nothing consumes the
    extra input data, so the server used to keep only one speculative read in flight: if
    that read brought input data, a `cancel` sent after it stayed unread and the waiter
    kept its place in the queue. The server must read ahead to notice the cancellation.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"grpc_stream_cancel_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"grpc_stream_cancel_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    send_cancel = threading.Event()

    def query_infos():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO FUNCTION null('x UInt8') FORMAT TSV",
            query_id=waiter_id,
            settings={"queue_max_wait_ms": "30000"},
            input_data=b"1\n",
            next_query_info=True,
        )
        for value in range(2, 5):
            yield clickhouse_grpc_pb2.QueryInfo(
                input_data=f"{value}\n".encode(), next_query_info=True
            )
        send_cancel.wait(timeout=60)
        yield clickhouse_grpc_pb2.QueryInfo(cancel=True)

    channel = grpc.insecure_channel(f"{node.ip_address}:{GRPC_PORT}")
    try:
        grpc.channel_ready_future(channel).result(timeout=10)
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)

        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))

        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        call = stub.ExecuteQueryWithStreamInput.future(query_infos())

        wait_for_queue_length(node, 1)
        send_cancel.set()

        # Well below `queue_max_wait_ms`, so the waiter can only leave the queue by cancellation.
        wait_for_queue_length(node, 0, timeout=10)
        call.result(timeout=10)
    finally:
        send_cancel.set()
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        pool.close()
        pool.join()
        channel.close()

    node.query("SYSTEM FLUSH LOGS query_log")
    started = node.query(
        f"SELECT count() FROM system.query_log WHERE query_id = '{waiter_id}' AND type = 'QueryStart'"
    ).strip()
    assert started == "0", f"The cancelled gRPC waiter was admitted, QueryStart count: {started}"


# Each chunk alone exceeds the read-ahead limit of 1 MiB.
GRPC_READ_AHEAD_CHUNK = b"1\n" * (1024 * 1024)


def grpc_read_ahead_external_tables_message():
    return clickhouse_grpc_pb2.QueryInfo(
        external_tables=[
            clickhouse_grpc_pb2.ExternalTable(
                name="ext",
                columns=[clickhouse_grpc_pb2.NameAndType(name="x", type="UInt8")],
                data=GRPC_READ_AHEAD_CHUNK,
                format="TSV",
            )
        ],
        next_query_info=True,
    ).SerializeToString()


def grpc_read_ahead_overwritten_input_data_message():
    # The singular field `input_data` occurs twice: first with a large value, then with a small one.
    # The parsed message keeps only the small value, so its serialized size is tiny,
    # but the server-side parser retains the capacity of the large string.
    return (
        clickhouse_grpc_pb2.QueryInfo(input_data=GRPC_READ_AHEAD_CHUNK).SerializeToString()
        + clickhouse_grpc_pb2.QueryInfo(input_data=b"1\n", next_query_info=True).SerializeToString()
    )


@pytest.mark.parametrize(
    "make_extra_message",
    [grpc_read_ahead_external_tables_message, grpc_read_ahead_overwritten_input_data_message],
    ids=["external_tables", "overwritten_input_data"],
)
def test_grpc_streaming_read_ahead_is_bounded_while_waiting_in_queue(started_cluster, make_extra_message):
    """
    While a streaming gRPC query waits in the admission queue, the server reads its extra
    `QueryInfo` messages ahead to notice an in-band `cancel`, but must buffer only a bounded
    amount of them. Extra messages can carry `external_tables` instead of `input_data`, and
    those must be charged against the limit too: otherwise a queued query could make the
    server accumulate an unbounded amount of external table data before it is admitted.
    The limit must also account for the memory retained by a message, not only its serialized
    size: a singular bytes field occurring several times in a message keeps the allocation
    of its largest occurrence.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"grpc_read_ahead_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"grpc_read_ahead_waiter_{prefix}"

    sent_chunks = 0

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    stop_sending = threading.Event()

    def query_infos():
        nonlocal sent_chunks
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO FUNCTION null('x UInt8') FORMAT TSV",
            query_id=waiter_id,
            settings={"queue_max_wait_ms": "30000"},
            input_data=b"1\n",
            next_query_info=True,
        ).SerializeToString()
        extra_message = make_extra_message()
        while not stop_sending.is_set():
            yield extra_message
            sent_chunks += 1
        yield clickhouse_grpc_pb2.QueryInfo(cancel=True).SerializeToString()

    channel = grpc.insecure_channel(f"{node.ip_address}:{GRPC_PORT}")
    try:
        grpc.channel_ready_future(channel).result(timeout=10)
        # Send already serialized messages, so that a message can contain a repeated singular field.
        execute_query_with_stream_input = channel.stream_unary(
            "/clickhouse.grpc.ClickHouse/ExecuteQueryWithStreamInput",
            request_serializer=lambda message: message,
            response_deserializer=clickhouse_grpc_pb2.Result.FromString,
        )

        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))

        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        call = execute_query_with_stream_input.future(query_infos())

        wait_for_queue_length(node, 1)

        # The server reads one extra message ahead per liveness poll (every 500 ms in this config).
        # Once the read-ahead limit is reached, it must stop reading, so after the HTTP/2 flow control
        # windows and socket buffers fill up, the client can make no more progress. Without the limit,
        # the client keeps pushing a chunk per poll for as long as the query is queued.
        time.sleep(3)
        sent_before = sent_chunks
        time.sleep(4)
        sent_after = sent_chunks
        # A call that failed meanwhile would stop consuming messages too: it must still be queued.
        assert not call.done(), f"The queued call ended before the measurement was over: {call.exception()}"
        assert get_prometheus_metric(node, "QueryAdmissionQueueLength") == 1
        assert sent_after - sent_before <= 1, (
            f"The server kept reading the external table data of a queued query: "
            f"{sent_after - sent_before} more chunks were sent"
        )
    finally:
        stop_sending.set()
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        pool.close()
        pool.join()

    try:
        call.result(timeout=30)
    except grpc.RpcError:
        pass
    channel.close()


def test_grpc_accept_dispatch_failure_keeps_other_calls_running(started_cluster):
    """
    A failure to start an accepted gRPC call, or to request the next call after accepting one,
    must neither destroy the started responder (gRPC still owns its `AsyncNotifyWhenDone` tag)
    nor stop the completion-queue thread: the failed call is cancelled, a call which is already
    running finishes normally, and the server keeps accepting new calls.
    """
    channel = grpc.insecure_channel(f"{node.ip_address}:{GRPC_PORT}")
    try:
        grpc.channel_ready_future(channel).result(timeout=10)
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)

        running_query_id = f"grpc_dispatch_failure_running_{uuid.uuid4().hex[:8]}"
        running_call = stub.ExecuteQuery.future(
            clickhouse_grpc_pb2.QueryInfo(query="SELECT sleep(3)", query_id=running_query_id)
        )
        wait_for_query_start(node, running_query_id)

        # The thread of the next accepted call fails to start: the call is cancelled.
        node.query("SYSTEM ENABLE FAILPOINT grpc_server_fail_to_start_call")
        with pytest.raises(grpc.RpcError) as failed_call:
            stub.ExecuteQuery(clickhouse_grpc_pb2.QueryInfo(query="SELECT 1"), timeout=30)
        assert failed_call.value.code() == grpc.StatusCode.CANCELLED

        # The next call is accepted, but the server fails to request the call after it.
        # The accepted call still runs, and the following one is accepted once the request is retried.
        node.query("SYSTEM ENABLE FAILPOINT grpc_server_fail_to_rearm_accept")
        for expected in (2, 3):
            result = stub.ExecuteQuery(
                clickhouse_grpc_pb2.QueryInfo(query=f"SELECT {expected}"), timeout=30
            )
            assert not result.HasField("exception"), result.exception.display_text
            assert result.output == f"{expected}\n".encode()

        # The call which was running all this time gets its result.
        result = running_call.result(timeout=30)
        assert not result.HasField("exception"), result.exception.display_text
        assert result.output == b"0\n"
    finally:
        node.query("SYSTEM DISABLE FAILPOINT grpc_server_fail_to_start_call")
        node.query("SYSTEM DISABLE FAILPOINT grpc_server_fail_to_rearm_accept")
        channel.close()


def check_client_disconnect_while_replacing_query(target):
    """
    Verify that a replacement query whose HTTP client disconnects while the old
    query is leaving the process list is not admitted for execution.

    The replacement cancels the original query and waits on `query_finished`.
    Closing its socket immediately after sending the request exercises the
    post-wakeup liveness check: once the original query disappears, the
    replacement must stop before it creates a second `QueryStart` entry.
    """
    query_id = f"replace_disconnect_{uuid.uuid4().hex[:8]}"
    pool = Pool(2)

    def run_victim():
        try:
            target.query(
                "SELECT sleep(30) FORMAT Null",
                settings={"function_sleep_max_microseconds_per_block": 0},
                query_id=query_id,
            )
        except Exception:
            pass  # Expected: the replacement cancels the victim.

    pool.apply_async(run_victim)
    wait_for_query_start(target, query_id)

    params = urllib.parse.urlencode({
        "query": "SELECT 'replacement ran'",
        "query_id": query_id,
        "replace_running_query": "1",
        "replace_running_query_max_wait_ms": "30000",
    })
    request = (
        f"GET /?{params} HTTP/1.1\r\n"
        f"Host: {target.ip_address}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    )

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5)
    sock.connect((target.ip_address, 8123))
    sock.sendall(request.encode())

    # Half-close right away instead of resetting the connection later. A `SHUT_WR`
    # delivers the request bytes and then a FIN, so the server still runs the request
    # but every liveness check on it reports the peer as closed from the very first
    # one. Waiting for an observable state and only then resetting the connection is
    # racy: the victim leaves the process list within a second of being cancelled, so
    # on a slow build the replacement can wake up, see the victim gone and pass its
    # post-wakeup liveness check before the reset is even sent.
    sock.shutdown(socket.SHUT_WR)

    # The replacement marks the victim as cancelled before it parks on `query_finished`,
    # so `is_cancelled = 1` on the still-running victim means the replacement has reached
    # that wait with an already-disconnected client.
    wait_for_query_cancelled(target, query_id)
    sock.close()

    try:
        wait_for_query_finish(target, query_id)
        target.query("SYSTEM FLUSH LOGS")
        starts = target.query(
            f"SELECT count() FROM system.query_log "
            f"WHERE query_id = '{query_id}' AND type = 'QueryStart'"
        ).strip()
        assert starts == "1", (
            "Disconnected replacement query was admitted for execution "
            f"(QueryStart count: {starts})"
        )
    finally:
        target.query(f"KILL QUERY WHERE query_id = '{query_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()


def test_client_disconnect_while_replacing_query(started_cluster):
    check_client_disconnect_while_replacing_query(node)


def test_client_disconnect_while_replacing_query_without_admission_queue(started_cluster):
    """
    The same check with `enable_query_admission_queue = 0` (the default).

    The FIFO admission queue is opt-in, but the connection-liveness check in the
    `replace_running_query` wait must not be: without it a disconnected client
    would still wait out `replace_running_query_max_wait_ms` and then run the
    replacement query against a socket nobody is reading.
    """
    check_client_disconnect_while_replacing_query(node_without_admission_queue)


def test_queue_wait_time_profile_event(started_cluster):
    """
    Verify that QueryAdmissionQueueWaitMicroseconds is recorded both globally
    (system.events) and per-query (system.query_log ProfileEvents map).

    Strategy:
    1. Saturate both slots with long-sleep blockers
    2. Submit a query that enters the admission queue
    3. After ~1s, kill blockers — the waiter accumulates measurable wait time
    4. Check:
       a. system.events has a non-zero global counter
       b. system.query_log has a per-query counter for the queued query
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"waittime_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"waittime_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # Submit a query that will queue up and wait for a blocker to finish
    def run_waiter():
        node.query(
            "SELECT 1",
            settings={"queue_max_wait_ms": 60000},
            query_id=waiter_id,
        )

    pool.apply_async(run_waiter)

    # Once the waiter is in the queue it accumulates a nonzero queue wait time; then kill blockers
    wait_for_queue_length(node, 1)
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    # All queries finished — slots are now free for diagnostic queries

    # Check global ProfileEvent via Prometheus (doesn't need a slot)
    resp = requests.get(f"http://{node.ip_address}:9363/metrics", timeout=5)
    resp.raise_for_status()
    global_wait_us = 0
    for line in resp.text.splitlines():
        m = re.match(r"^ClickHouseProfileEvents_QueryAdmissionQueueWaitMicroseconds\s+(\d+)", line)
        if m:
            global_wait_us = int(m.group(1))
            break

    assert global_wait_us > 0, (
        f"Expected global QueryAdmissionQueueWaitMicroseconds > 0, got {global_wait_us}"
    )

    # Check per-query ProfileEvent in query_log
    node.query("SYSTEM FLUSH LOGS")

    per_query_wait_us = node.query(
        f"SELECT ProfileEvents['QueryAdmissionQueueWaitMicroseconds'] "
        f"FROM system.query_log "
        f"WHERE query_id = '{waiter_id}' AND type = 'QueryFinish'"
    ).strip()

    assert per_query_wait_us != "", (
        f"Query {waiter_id} not found in query_log"
    )
    assert int(per_query_wait_us) > 0, (
        f"Expected per-query wait time > 0, got {per_query_wait_us}"
    )


def get_prometheus_profile_event(node, event_name, timeout=5):
    """Read a global ProfileEvent counter from the Prometheus /metrics endpoint.

    Like `get_prometheus_metric`, this bypasses the query pipeline, so it works
    while every execution slot is occupied.
    """
    resp = requests.get(f"http://{node.ip_address}:9363/metrics", timeout=timeout)
    resp.raise_for_status()
    pattern = rf"^ClickHouseProfileEvents_{event_name}\s+(\d+)"
    for line in resp.text.splitlines():
        m = re.match(pattern, line)
        if m:
            return int(m.group(1))
    return 0


def test_timed_out_waiter_records_wait_time(started_cluster):
    """
    Verify that a waiter which times out in the admission queue still contributes
    its waiting time to `QueryAdmissionQueueWaitMicroseconds`.

    The event is documented as the total time spent waiting in the FIFO admission
    queue, and a timed-out waiter is exactly the overload case that spends the most
    time queued, so it must not report zero.

    Strategy:
    1. Read the global counter
    2. Saturate both slots
    3. Submit a query with a short `queue_max_wait_ms` — it times out in the queue
    4. The global counter must have grown by roughly the timeout
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"timedout_wait_blocker_{prefix}_{i}" for i in range(2)]
    timeout_ms = 2000

    before_us = get_prometheus_profile_event(
        node, "QueryAdmissionQueueWaitMicroseconds"
    )

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    error = node.query_and_get_error(
        "SELECT 1",
        settings={"queue_max_wait_ms": timeout_ms},
    )
    assert "TOO_MANY_SIMULTANEOUS_QUERIES" in error

    after_us = get_prometheus_profile_event(
        node, "QueryAdmissionQueueWaitMicroseconds"
    )

    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    # Allow for scheduling slack: require at least half of the configured timeout.
    assert after_us - before_us >= timeout_ms * 1000 / 2, (
        f"Expected the timed-out waiter to add ~{timeout_ms} ms of queue wait time, "
        f"got {after_us - before_us} us (before={before_us}, after={after_us})"
    )


def test_reload_config_bypasses_admission_queue(started_cluster):
    """
    Verify that `SYSTEM RELOAD CONFIG` is not subject to admission control.

    `SYSTEM RELOAD CONFIG` is the way to raise `max_concurrent_queries` at runtime.
    If it queued behind the very limit it raises, the documented relief path would be
    unavailable exactly when it is needed, so it must run while the limit is saturated
    and its effect must reach the already queued waiters.

    Strategy:
    1. Saturate both slots and queue one waiter behind them
    2. Raise `max_concurrent_queries` in the config file and apply it with
       `SYSTEM RELOAD CONFIG` — the command itself must not queue or time out
    3. The queued waiter is admitted on the newly raised limit, while the blockers
       are still running
    4. Restore the original limit
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"reload_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"reload_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    def run_waiter():
        node.query(
            "SELECT sleep(3) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=waiter_id,
        )

    pool.apply_async(run_waiter)
    wait_for_queue_length(node, 1)

    reload_id = f"reload_command_{prefix}"
    try:
        set_max_concurrent_queries(node, 4)

        # Both slots are busy: this must not queue behind them, and must not time out.
        node.query("SYSTEM RELOAD CONFIG", settings={"queue_max_wait_ms": 5000}, query_id=reload_id)

        # The relief is effective: the queued waiter starts while the blockers still run.
        wait_for_query_start(node, waiter_id)
        assert get_prometheus_metric(node, "QueryAdmissionQueueLength") == 0

        # The background config reloader could also raise the limit and admit the command if it had
        # queued, so check that it never entered the queue.
        node.query("SYSTEM FLUSH LOGS query_log")
        queue_wait = node.query(
            f"SELECT ProfileEvents['QueryAdmissionQueueWaitMicroseconds'] FROM system.query_log "
            f"WHERE query_id = '{reload_id}' AND type = 'QueryFinish'"
        ).strip()
        assert queue_wait == "0", f"`SYSTEM RELOAD CONFIG` waited in the admission queue: {queue_wait!r}"
    finally:
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        node.query(f"KILL QUERY WHERE query_id = '{waiter_id}' SYNC SETTINGS kill_throw_if_noop = false")

        pool.close()
        pool.join()

        set_max_concurrent_queries(node, 2)
        node.query("SYSTEM RELOAD CONFIG")
        wait_for_max_concurrent_queries(node, 2)


def test_max_execution_time_fallback_timeout(started_cluster):
    """
    Verify that when queue_max_wait_ms is 0 (default), the admission queue
    uses max_execution_time as the wait timeout.

    Strategy:
    1. Saturate both slots with blocker queries
    2. Submit a query with queue_max_wait_ms=0 but max_execution_time=1 (1 second)
    3. The query should timeout in the admission queue after ~1 second
    4. Error should be TOO_MANY_SIMULTANEOUS_QUERIES
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"fallback_blocker_{prefix}_{i}" for i in range(2)]

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # queue_max_wait_ms=0 (default), max_execution_time=1s
    # The effective wait timeout should be 1000ms (from max_execution_time)
    start = time.monotonic()
    error = node.query_and_get_error(
        "SELECT 1",
        settings={
            "queue_max_wait_ms": 0,
            "max_execution_time": 1,
        },
    )
    elapsed = time.monotonic() - start

    assert "TOO_MANY_SIMULTANEOUS_QUERIES" in error, (
        f"Expected TOO_MANY_SIMULTANEOUS_QUERIES, got: {error}"
    )
    # Should take ~1s (max_execution_time), not instant
    assert elapsed >= 0.8, (
        f"Expected ~1s wait (max_execution_time fallback), but only waited {elapsed:.2f}s"
    )
    assert elapsed < 5, (
        f"Waited too long ({elapsed:.2f}s), expected ~1s"
    )

    # Clean up
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()


def test_no_timeout_when_both_zero(started_cluster):
    """
    Verify that when both queue_max_wait_ms=0 and max_execution_time=0,
    the query waits in the admission queue (capped at DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC)
    rather than timing out immediately.

    Strategy:
    1. Saturate both slots with blocker queries
    2. Submit a query with both timeouts at 0 — it should wait (not instant reject)
    3. After 2 seconds, confirm the query is still waiting (not timed out)
    4. Kill a blocker to free a slot — the waiting query should succeed
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"noto_blocker_{prefix}_{i}" for i in range(2)]
    waiter_id = f"noto_waiter_{prefix}"

    pool = Pool(4)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))

    for qid in blocker_ids:
        wait_for_query_start(node, qid)

    # Submit a query with no timeout — should wait indefinitely
    waiter_result = [None]

    def run_waiter():
        try:
            result = node.query(
                "SELECT 'waited_ok'",
                settings={
                    "queue_max_wait_ms": 0,
                    "max_execution_time": 0,
                },
                query_id=waiter_id,
            )
            waiter_result[0] = result.strip()
        except Exception as e:
            waiter_result[0] = f"ERROR: {e}"

    pool.apply_async(run_waiter)

    # Wait 2 seconds — the query should still be waiting (not timed out)
    time.sleep(2)

    # Verify the waiter is in the admission queue (metric > 0)
    queue_len = get_prometheus_metric(node, "QueryAdmissionQueueLength")
    assert queue_len >= 1, (
        f"Expected queue length >= 1 (query should be waiting), got {queue_len}"
    )

    # Kill one blocker to free a slot — the waiting query should get admitted
    node.query(f"KILL QUERY WHERE query_id = '{blocker_ids[0]}' SYNC SETTINGS kill_throw_if_noop = false")

    # Wait for the waiter to be admitted
    wait_for_queue_length(node, 0)

    # Kill the remaining blocker
    node.query(f"KILL QUERY WHERE query_id = '{blocker_ids[1]}' SYNC SETTINGS kill_throw_if_noop = false")

    pool.close()
    pool.join()

    assert waiter_result[0] == "waited_ok", (
        f"Expected 'waited_ok', got: {waiter_result[0]}"
    )


def test_runtime_unlimit_drains_admission_queue(started_cluster):
    """
    Verify that switching `max_concurrent_queries` to 0 (unlimited) at runtime
    drains queued waiters instead of stranding them until `queue_max_wait_ms`.

    Without `setMaxSize` draining the queue on config reload, finishing queries
    decrement `admission_running` (they don't transfer the slot) and new queries
    bypass admission entirely when `max_size == 0`, so existing waiters would be
    stuck until their timeout. Here the blockers keep running, so the only way
    the waiters can finish is by being drained on reload.

    Strategy:
    1. Saturate both slots with long blockers
    2. Submit 3 waiters — they enter the admission queue
    3. Reload config with max_concurrent_queries=0 (unlimited)
    4. All 3 waiters drain and finish quickly, while blockers still run
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"unlimit_blocker_{prefix}_{i}" for i in range(2)]
    waiter_ids = [f"unlimit_waiter_{prefix}_{i}" for i in range(3)]

    pool = Pool(10)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    def run_waiter(qid):
        node.query(
            "SELECT 1 FORMAT Null",
            settings={"queue_max_wait_ms": 60000},
            query_id=qid,
        )

    try:
        # Baseline limit must be active before we saturate it (slots are free here).
        wait_for_max_concurrent_queries(node, 2)

        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))
        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        for qid in waiter_ids:
            pool.apply_async(run_waiter, (qid,))

        # All 3 waiters should be queued (both slots are held by blockers).
        wait_for_queue_length(node, 3)

        # Switch to unlimited at runtime — the background reloader must drain the
        # queue even though the blockers keep holding their slots (the blockers
        # never finish on their own within the test, so the drain is the only path).
        set_max_concurrent_queries(node, 0)

        # Waiters drain and finish; the queue empties.
        wait_for_queue_length(node, 0)
        for qid in waiter_ids:
            wait_for_query_finish(node, qid)

        node.query("SYSTEM FLUSH LOGS")
        id_list = ", ".join(f"'{qid}'" for qid in waiter_ids)
        finished = node.query(
            f"""
            SELECT count()
            FROM system.query_log
            WHERE query_id IN ({id_list}) AND type = 'QueryFinish'
            """
        ).strip()
        assert int(finished) == len(waiter_ids), (
            f"Expected all {len(waiter_ids)} waiters to finish after unlimiting, got {finished}"
        )
    finally:
        # KILL QUERY bypasses admission, so it works even with a full queue.
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        # Restore the original limit and confirm it before the next test runs.
        set_max_concurrent_queries(node, 2)
        wait_for_max_concurrent_queries(node, 2)


def test_runtime_increase_preserves_fifo(started_cluster):
    """
    Verify that raising `max_concurrent_queries` at runtime hands the freed
    slots to the oldest queued waiters first (FIFO is not violated).

    Strategy:
    1. Saturate both slots with long blockers
    2. Submit 3 waiters one at a time, confirming each enters the queue before
       the next, so the FIFO order is deterministically waiter_0 < 1 < 2
    3. Raise max_concurrent_queries from 2 to 3 — exactly one slot opens for the
       queue, so exactly one waiter (the oldest) must be admitted
    4. Verify the oldest waiter is now running and the two younger ones are still
       queued (queue length 2)
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"fifo_blocker_{prefix}_{i}" for i in range(2)]
    waiter_ids = [f"fifo_waiter_{prefix}_{i}" for i in range(3)]

    pool = Pool(10)

    def run_long(qid):
        # Long-running so an admitted waiter keeps holding its slot, which lets
        # us observe exactly which waiter was admitted.
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    try:
        # Baseline limit must be active before we saturate it (slots are free here).
        wait_for_max_concurrent_queries(node, 2)

        for qid in blocker_ids:
            pool.apply_async(run_long, (qid,))
        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        # Submit waiters one at a time, establishing a deterministic FIFO order.
        for i, qid in enumerate(waiter_ids):
            pool.apply_async(run_long, (qid,))
            wait_for_queue_length(node, i + 1)

        # Raise the limit by one: admission_running is 2 (blockers), so exactly
        # one waiter — the oldest — is drained from the front of the queue.
        set_max_concurrent_queries(node, 3)

        # The oldest waiter must now be running.
        wait_for_query_start(node, waiter_ids[0])

        # The two younger waiters must still be queued, not overtaken.
        wait_for_queue_length(node, 2)
        for qid in waiter_ids[1:]:
            running = node.query(
                f"SELECT count() FROM system.processes WHERE query_id = '{qid}'"
            ).strip()
            assert running == "0", (
                f"Waiter {qid} was admitted out of FIFO order (oldest must go first)"
            )
    finally:
        # Drain the queue (unlimited) so every remaining waiter is admitted and
        # therefore appears in system.processes — a queued waiter is not yet
        # killable, so killing before draining would let cleanup block on the
        # 30s sleep.
        set_max_concurrent_queries(node, 0)
        for qid in waiter_ids:
            try:
                wait_for_query_start(node, qid, timeout=10)
            except RuntimeError:
                pass  # already finished or never admitted
        for qid in blocker_ids + waiter_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        # Restore the original limit and confirm it before the next test runs.
        set_max_concurrent_queries(node, 2)
        wait_for_max_concurrent_queries(node, 2)


def test_normal_release_preserves_fifo(started_cluster):
    """
    Verify that releasing a single admission slot on ordinary query completion
    hands it to the oldest queued waiter first (FIFO is not violated).

    `test_runtime_increase_preserves_fifo` only proves FIFO for the runtime
    `setMaxSize` drain path (a `max_concurrent_queries` increase). This test
    covers the normal release path instead: a running query finishes and its
    `ProcessListEntry` teardown calls `releaseAdmissionSlotLocked`, which must
    transfer the freed slot to the *front* of the queue. A regression that
    granted from the back of `admission_queue` would still pass
    `test_all_queued_queries_admitted` (which only checks eventual completion,
    not admission order), so this asserts the ordering of the handoff directly.

    Strategy (server config: max_concurrent_queries = 2):
    1. Saturate both slots with two long blockers.
    2. Submit 3 waiters one at a time, confirming each enters the queue before
       the next, so the FIFO order is deterministically waiter_0 < 1 < 2.
    3. KILL exactly one blocker. Its `ProcessListEntry` teardown releases exactly
       one admission slot through `releaseAdmissionSlotLocked`, transferring it
       to the front waiter.
    4. Verify the oldest waiter is now running and the two younger ones are still
       queued (queue length 2), i.e. not overtaken.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"normfifo_blocker_{prefix}_{i}" for i in range(2)]
    waiter_ids = [f"normfifo_waiter_{prefix}_{i}" for i in range(3)]

    pool = Pool(10)

    def run_long(qid):
        # Long-running so an admitted waiter keeps holding its slot, which lets
        # us observe exactly which waiter was admitted.
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    try:
        # Baseline limit must be active before we saturate it (slots are free here).
        wait_for_max_concurrent_queries(node, 2)

        for qid in blocker_ids:
            pool.apply_async(run_long, (qid,))
        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        # Submit waiters one at a time, establishing a deterministic FIFO order.
        for i, qid in enumerate(waiter_ids):
            pool.apply_async(run_long, (qid,))
            wait_for_queue_length(node, i + 1)

        # Release exactly one slot via the normal path: kill a single blocker.
        # Its teardown frees one admission slot, which `releaseAdmissionSlotLocked`
        # must hand to the front (oldest) waiter — not to a younger one.
        node.query(f"KILL QUERY WHERE query_id = '{blocker_ids[0]}' SYNC SETTINGS kill_throw_if_noop = false")

        # The oldest waiter must now be running.
        wait_for_query_start(node, waiter_ids[0])

        # Exactly one slot opened, so the two younger waiters must still be
        # queued, not overtaken.
        wait_for_queue_length(node, 2)
        for qid in waiter_ids[1:]:
            running = node.query(
                f"SELECT count() FROM system.processes WHERE query_id = '{qid}'"
            ).strip()
            assert running == "0", (
                f"Waiter {qid} was admitted out of FIFO order (oldest must go first)"
            )
    finally:
        # Drain the queue (unlimited) so every remaining waiter is admitted and
        # therefore appears in system.processes — a queued waiter is not yet
        # killable, so killing before draining would let cleanup block on the
        # 30s sleep.
        set_max_concurrent_queries(node, 0)
        for qid in waiter_ids:
            try:
                wait_for_query_start(node, qid, timeout=10)
            except RuntimeError:
                pass  # already finished or never admitted
        for qid in blocker_ids + waiter_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        # Restore the original limit and confirm it before the next test runs.
        set_max_concurrent_queries(node, 2)
        wait_for_max_concurrent_queries(node, 2)


def test_secondary_limit_not_rejected_on_early_release(started_cluster):
    """
    Regression test for the admission handoff vs secondary concurrency limits.

    The admission slot is released early in `executeQuery` (same timing as the
    resource-scheduler `QuerySlot`), before the finishing query's
    `ProcessListEntry` destructor decrements `non_internal_processes` (and the
    per-user counter). When `max_concurrent_queries_for_all_users` (or
    `max_concurrent_queries_for_user`) equals `max_concurrent_queries`, a waiter
    that just received the transferred admission slot used to reach the secondary
    check while the finishing query was still counted, and was rejected with
    `TOO_MANY_SIMULTANEOUS_QUERIES` ("for all users"/"for user") — whereas the
    legacy `max_size` path would keep it waiting and then run it.

    The fix makes the FIFO path wait on `query_finished` for the in-flight
    teardown to drain (bounded by `queue_max_wait_ms`) instead of throwing. With
    the fix every query completes; without it some intermittently fail at the
    secondary-limit check.

    The window between early release and destructor is short, so we drive a
    steady stream of naturally-finishing queries (not killed — a killed query
    releases its slot only in the destructor, so it never opens the window) and
    assert that none is rejected by the secondary limits.
    """
    # server config: max_concurrent_queries = 2.
    limit = 2

    for setting in ("max_concurrent_queries_for_all_users", "max_concurrent_queries_for_user"):
        prefix = uuid.uuid4().hex[:8]
        num_queries = 60
        pool = Pool(num_queries)

        errors = []

        def run_query(i):
            try:
                # A tiny bit of real work so the queries genuinely contend for the
                # two slots and finish naturally, producing admission handoffs.
                node.query(
                    "SELECT sum(number) FROM numbers(200000) FORMAT Null",
                    settings={
                        setting: limit,
                        "queue_max_wait_ms": 60000,
                    },
                    query_id=f"sec_{setting}_{prefix}_{i}",
                )
            except Exception as e:
                errors.append(str(e))

        for i in range(num_queries):
            pool.apply_async(run_query, (i,))
        pool.close()
        pool.join()

        # No query may be rejected by the secondary limit: the waiter held a valid
        # admission slot and must wait out the early-release window, not fail.
        # Any other error means the queries did not complete either, so it fails the test too.
        offending = [e for e in errors if "Too many simultaneous queries" in e]
        assert not offending, (
            f"{setting}: {len(offending)}/{num_queries} queries were rejected by the "
            f"secondary concurrency limit while holding an admission slot; "
            f"first error: {offending[0]}"
        )
        assert not errors, f"{setting}: {len(errors)}/{num_queries} queries failed; first errors: {errors[:3]}"


def test_secondary_limit_not_rejected_on_early_release_default_wait(started_cluster):
    """
    Same regression as `test_secondary_limit_not_rejected_on_early_release`, but for
    the default `queue_max_wait_ms = 0` path.

    With `queue_max_wait_ms = 0` the FIFO admission wait falls back to
    `max_execution_time` (then 300s). The secondary-limit checks used to gate their
    post-handoff wait on `queue_max_wait_ms` directly, so with the default value of
    `0` they threw `TOO_MANY_SIMULTANEOUS_QUERIES` immediately instead of waiting for
    the finishing query's `ProcessListEntry` destructor to drain the counter — even
    though the waiter already held a valid admission slot.

    The fix makes both secondary checks wait on `query_finished` until the shared
    admission deadline (derived from the effective admission budget) whenever an
    admission slot was transferred, so the default path waits out the early-release
    window too. A generous `max_execution_time` bounds the fallback budget so a genuine
    failure still terminates the test instead of hanging for 300s.
    """
    # server config: max_concurrent_queries = 2.
    limit = 2

    for setting in ("max_concurrent_queries_for_all_users", "max_concurrent_queries_for_user"):
        prefix = uuid.uuid4().hex[:8]
        num_queries = 60
        pool = Pool(num_queries)

        errors = []

        def run_query(i):
            try:
                node.query(
                    "SELECT sum(number) FROM numbers(200000) FORMAT Null",
                    settings={
                        setting: limit,
                        # Default admission wait: queue_max_wait_ms = 0 → falls back to
                        # max_execution_time for the effective budget.
                        "queue_max_wait_ms": 0,
                        "max_execution_time": 60,
                    },
                    query_id=f"secdef_{setting}_{prefix}_{i}",
                )
            except Exception as e:
                errors.append(str(e))

        for i in range(num_queries):
            pool.apply_async(run_query, (i,))
        pool.close()
        pool.join()

        offending = [e for e in errors if "Too many simultaneous queries" in e]
        assert not offending, (
            f"{setting} (default queue_max_wait_ms): {len(offending)}/{num_queries} queries "
            f"were rejected by the secondary concurrency limit while holding an admission "
            f"slot; first error: {offending[0]}"
        )
        assert not errors, (
            f"{setting} (default queue_max_wait_ms): {len(errors)}/{num_queries} queries failed; "
            f"first errors: {errors[:3]}"
        )


def test_fast_path_slot_not_hoarded_at_secondary_limit(started_cluster):
    """
    Regression test for admission-slot hoarding at the secondary concurrency limits.

    The secondary-limit checks used to park a slot-holding query on `query_finished`
    until the shared admission deadline whenever the limit was full: a query that hit
    a full `max_concurrent_queries_for_user` (or query-kind) limit waited for up to
    the whole admission budget while still holding a global admission slot — so a
    query of a different user (or kind) arriving meanwhile had to queue even though
    a global execution slot was actually idle.

    The fix bounds that wait by the early-release teardown drain
    (`admission_pending_teardowns`): once no finishing query is still counted toward
    the secondary counters, a full limit is genuinely full of running queries, and
    the query is rejected immediately instead of parking; the rollback guard then
    hands its slot to the next waiter.

    Scenario (server config: max_concurrent_queries = 2):
    1. A (user `default`) runs a long query — 1 of 2 global slots used.
    2. B (user `default`, `max_concurrent_queries_for_user = 1`) arrives: takes the
       fast path, hits the per-user limit, which is full of genuinely running
       queries (no teardown in flight). It must be rejected immediately, releasing
       its slot — not park until the admission deadline.
    3. C (a different user) arrives: it must run immediately on the free global
       slot, not queue behind B.
    """
    prefix = uuid.uuid4().hex[:8]
    a_id = f"hoard_a_{prefix}"
    other_user = f"admission_other_{prefix}"

    node.query(f"CREATE USER {other_user} IDENTIFIED WITH no_password")
    pool = Pool(2)

    try:
        # A: occupies one global slot and the whole per-user budget used by B.
        def run_blocker():
            node.query(
                "SELECT sleep(30) FORMAT Null",
                settings={"function_sleep_max_microseconds_per_block": 0},
                query_id=a_id,
            )

        pool.apply_async(run_blocker)
        wait_for_query_start(node, a_id)

        # B: fast path (1 of 2 slots used), then the per-user limit is full because
        # of A. Without the fix it parks here for up to max_execution_time (60s)
        # holding the second global slot; with the fix it fails immediately.
        b_result = {}

        def run_secondary_limited():
            start = time.monotonic()
            try:
                node.query(
                    "SELECT 1 FORMAT Null",
                    settings={
                        "max_concurrent_queries_for_user": 1,
                        "max_execution_time": 60,
                    },
                    query_id=f"hoard_b_{prefix}",
                )
                b_result["error"] = None
            except Exception as e:
                b_result["error"] = str(e)
            b_result["elapsed"] = time.monotonic() - start

        b_future = pool.apply_async(run_secondary_limited)
        # Give B time to reach the per-user limit (without the fix: to park there).
        time.sleep(2)

        # C: different user, different per-user budget. Must run on the free global
        # slot right away. Without the fix, B holds that slot, so C queues in
        # admission and times out after its effective budget (max_execution_time).
        c_start = time.monotonic()
        node.query(
            "SELECT 1 FORMAT Null",
            settings={"max_execution_time": 10},
            query_id=f"hoard_c_{prefix}",
            user=other_user,
        )
        c_elapsed = time.monotonic() - c_start

        # A must still be running — C ran concurrently, not after A's teardown.
        assert node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{a_id}'"
        ).strip() == "1", "Blocker query finished too early, the test is inconclusive"

        assert c_elapsed < 8, (
            f"Query of another user took {c_elapsed:.1f}s — it queued behind the "
            f"secondary-limit waiter that hoarded a fast-path admission slot"
        )

        b_future.get(timeout=70)
        assert b_result["error"] is not None and "Too many simultaneous queries for user" in b_result["error"], (
            f"Expected the fast-path query to be rejected at the per-user limit, got: {b_result['error']}"
        )
        assert b_result["elapsed"] < 8, (
            f"Fast-path query waited {b_result['elapsed']:.1f}s at the per-user limit "
            f"instead of failing immediately (legacy behavior)"
        )
    finally:
        node.query(f"KILL QUERY WHERE query_id = '{a_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        node.query(f"DROP USER IF EXISTS {other_user}")


def test_all_users_limit_waits_for_queue_max_wait_ms(started_cluster):
    """
    `max_concurrent_queries_for_all_users` keeps its legacy contract with the
    admission queue enabled: a query that takes a free admission slot and finds the
    all-users limit full of genuinely running queries waits for up to
    `queue_max_wait_ms` instead of failing fast (unlike the per-user and per-kind
    limits, where a parked query would hoard a slot that other users or query kinds
    could use).

    Scenario (server config: max_concurrent_queries = 2):
    1. A runs a long query — 1 of 2 global slots used.
    2. B (`max_concurrent_queries_for_all_users = 1`, `queue_max_wait_ms = 60000`)
       takes the free slot on the fast path and hits the full all-users limit.
    3. A is killed after B has been waiting for a while; B must then run.
    """
    prefix = uuid.uuid4().hex[:8]
    a_id = f"allusers_a_{prefix}"
    b_id = f"allusers_b_{prefix}"
    pool = Pool(2)
    try:
        pool.apply_async(
            node.query,
            ("SELECT sleep(30) FORMAT Null",),
            {
                "query_id": a_id,
                "settings": {"function_sleep_max_microseconds_per_block": 0},
            },
        )
        wait_for_query_start(node, a_id)

        b_future = pool.apply_async(
            node.query,
            ("SELECT 1 FORMAT Null",),
            {
                "query_id": b_id,
                "settings": {
                    "max_concurrent_queries_for_all_users": 1,
                    "queue_max_wait_ms": 60000,
                },
            },
        )
        # Wait until B is parked at the all-users limit. With fast-fail it would be rejected instead.
        wait_for_concurrency_limit_waiting(node, 1)
        assert not b_future.ready(), (
            f"B finished before the blocker was released: {b_future.get()}"
        )

        node.query(f"KILL QUERY WHERE query_id = '{a_id}' SYNC SETTINGS kill_throw_if_noop = false")
        # Raises if B was rejected with `TOO_MANY_SIMULTANEOUS_QUERIES`.
        b_future.get(timeout=60)
    finally:
        node.query(f"KILL QUERY WHERE query_id = '{a_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()


def test_zero_to_finite_reload_enforces_limit(started_cluster):
    """
    Regression test for a runtime `max_concurrent_queries` reload from `0`
    (unlimited) to a finite value `N`.

    While `max_concurrent_queries == 0` the primary limit is unlimited, so queries
    are admitted without a FIFO wait. They must still be *counted* as holding
    admission slots, so that when the limit is later reloaded to a finite `N` the
    already-running queries are reflected in `admission_running`. Without that, the
    next `N` arrivals would observe `admission_running == 0`, take the fast path,
    and run even though more than `N` queries are already running — so the finite
    limit would not take effect until the pre-limit queries happened to drain.

    With the fix, a tracked (non-internal, non-unlimited) query holds an admission
    slot for its whole lifetime whenever the feature is enabled, even while
    unlimited, so the `0 -> N` reload immediately enforces `N` against the queries
    that were admitted while the limit was unlimited.

    Strategy (server config: max_concurrent_queries = 2):
    1. Switch to unlimited (`max_concurrent_queries = 0`) at runtime.
    2. Start 3 long queries (> N = 2). They all run concurrently (none queues).
    3. Reload back to `max_concurrent_queries = 2`.
    4. Assert a new query is now rejected (queued, then timed out) rather than
       running on the fast path — the limit is enforced against the 3 already
       running queries.
    5. Drain below the limit (kill all but one). A new query must run again, proving
       no slot was leaked across the transition.
    """
    prefix = uuid.uuid4().hex[:8]
    blocker_ids = [f"zerofin_blocker_{prefix}_{i}" for i in range(3)]

    pool = Pool(10)

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={
                "function_sleep_max_microseconds_per_block": 0,
                "queue_max_wait_ms": 60000,
            },
            query_id=qid,
        )

    try:
        # 1. Go unlimited at runtime. Slots are free here, so this confirming query
        #    is not itself subject to admission.
        set_max_concurrent_queries(node, 0)
        wait_for_max_concurrent_queries(node, 0)

        # 2. Start 3 concurrent queries while unlimited — more than the finite limit
        #    we will reload to. All of them run; none enters the queue.
        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))
        for qid in blocker_ids:
            wait_for_query_start(node, qid)
        assert get_prometheus_metric(node, "QueryAdmissionQueueLength") == 0

        # 3. Reload to a finite limit below the running count.
        set_max_concurrent_queries(node, 2)

        # 4. The new limit must be enforced against the already-running queries: a
        #    fresh query is queued and times out, instead of running on the fast
        #    path. Poll because the background reloader applies the change
        #    asynchronously; before it does, a probe simply runs (still unlimited)
        #    and we retry. Once enforced, every probe is rejected. With the bug the
        #    pre-limit queries are not counted, so the probe always runs and this
        #    never becomes true (the test then fails by timeout).
        deadline = time.monotonic() + 15
        enforced = False
        while time.monotonic() < deadline:
            _, error = node.query_and_get_answer_with_error(
                "SELECT 1",
                settings={"queue_max_wait_ms": 1000},
            )
            if "TOO_MANY_SIMULTANEOUS_QUERIES" in error:
                enforced = True
                break
            time.sleep(0.2)
        assert enforced, (
            "0 -> N reload did not enforce max_concurrent_queries: new queries kept "
            "running on the fast path even though more than N were already running"
        )

        # 5. Drain below the limit: with only one of the three queries left running,
        #    admission_running drops under N and queries are admitted again.
        for qid in blocker_ids[1:]:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        deadline = time.monotonic() + 15
        admitted = False
        while time.monotonic() < deadline:
            answer, error = node.query_and_get_answer_with_error(
                "SELECT 42",
                settings={"queue_max_wait_ms": 2000},
            )
            if error == "" and answer.strip() == "42":
                admitted = True
                break
            time.sleep(0.2)
        assert admitted, (
            "after draining below the limit, queries were still rejected — a slot was "
            "leaked across the 0 -> N transition"
        )
    finally:
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        # Restore the baseline limit for subsequent tests.
        set_max_concurrent_queries(node, 2)
        wait_for_max_concurrent_queries(node, 2)


def test_background_query_ignores_the_submitting_connection(started_cluster):
    """
    A query submitted with `run_query_in_background = 1` is detached from the
    connection that submitted it: `executeQueryInBackground` copies the query
    context and schedules the real query on a background pool thread, while the
    protocol handler returns immediately and the `HTTPServerRequest` it captured is
    destroyed.

    That context copy used to carry the connection-liveness callback installed for
    the admission queue, so a background query parking in the admission wait polled
    transport state belonging to a request that no longer exists, and hanging up
    cancelled a query that is by definition detached from the connection. The
    callback is now cleared on the background context.

    Strategy: saturate both execution slots, submit a background `INSERT` over a raw
    socket so that it has to queue, close that socket, and check that the waiter
    stays in the queue for several alive-check intervals and still runs once a slot
    frees.
    """
    prefix = uuid.uuid4().hex[:8]
    table = f"bg_admission_{prefix}"
    node.query(f"CREATE TABLE default.{table} (n UInt8) ENGINE = Memory")

    blocker_ids = [f"bg_blocker_{prefix}_{i}" for i in range(2)]
    pool = Pool(4)

    def run_blocker(qid):
        try:
            node.query(
                "SELECT sleep(30) FORMAT Null",
                settings={
                    "function_sleep_max_microseconds_per_block": 0,
                    "queue_max_wait_ms": 60000,
                },
                query_id=qid,
            )
        except Exception:
            pass

    sock = None
    try:
        for qid in blocker_ids:
            pool.apply_async(run_blocker, (qid,))
        for qid in blocker_ids:
            wait_for_query_start(node, qid)

        params = urllib.parse.urlencode({
            "query": f"INSERT INTO default.{table} SELECT 1",
            "run_query_in_background": "1",
            "queue_max_wait_ms": "60000",
        })
        # `POST`: over HTTP, `GET` implies readonly mode, which rejects `INSERT`.
        http_request = (
            f"POST /?{params} HTTP/1.1\r\n"
            f"Host: {node.ip_address}\r\n"
            f"Content-Length: 0\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        )

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect((node.ip_address, 8123))
        sock.sendall(http_request.encode())

        # The background `INSERT` has to queue: both slots are taken by the blockers.
        wait_for_queue_length(node, 1)

        # Drop the submitting connection. `Connection: close` already made the handler
        # finish with the request, and the RST makes any liveness check on it report a
        # dead client — which must not affect the detached query.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b'\x01\x00\x00\x00\x00\x00\x00\x00')
        sock.close()
        sock = None

        # Four alive-check intervals (`admission_queue_alive_check_interval_ms` = 500 ms
        # in this node's config): a query still consulting the submitting connection
        # would have been cancelled well within this window.
        time.sleep(2)
        queue_len = get_prometheus_metric(node, "QueryAdmissionQueueLength")
        assert queue_len == 1, (
            f"the background query left the admission queue after its submitting "
            f"connection was closed (queue length {queue_len}); a detached query must "
            f"not inherit the connection liveness callback"
        )

        # Free the slots: the background query must now be admitted and actually run.
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        deadline = time.monotonic() + 30
        inserted = "0"
        while time.monotonic() < deadline:
            inserted = node.query(f"SELECT count() FROM default.{table}").strip()
            if inserted == "1":
                break
            time.sleep(0.2)
        assert inserted == "1", (
            f"the background query did not run after a slot became free (rows: {inserted})"
        )
    finally:
        if sock is not None:
            sock.close()
        for qid in blocker_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        node.query(f"DROP TABLE IF EXISTS default.{table} SYNC")


def test_client_disconnect_at_secondary_limit_wakeup(started_cluster):
    """
    A waiter that already holds a transferred admission slot and is parked at a
    secondary concurrency limit must not run its query if the client disappeared in
    the very interval in which the limit became satisfiable.

    The wait loop in `passes_secondary_limit` polls client liveness between wakeups,
    but it exits as soon as the limit clears — so a disconnect racing with the
    finishing query's teardown used to slip past every check and let a dead client's
    query execute while holding the slot. A post-wakeup recheck (the same one the
    FIFO admission wait does) closes that window.

    Strategy:
    1. Run a victim `SELECT` over a raw socket with `wait_end_of_query = 1` and a
       result larger than the socket buffers. The response is written only in the
       query-finish callback, which runs *after* the admission slot is released
       early — so the victim sits in the early-release teardown window for as long
       as we refuse to read it, still counted in `non_internal_processes`.
    2. Send a second query over another raw socket with
       `max_concurrent_queries_for_all_users = 1`. It takes the freed admission slot
       on the fast path and then parks at the secondary limit, because a teardown is
       pending and draining it can clear the limit.
    3. Half-close that socket and immediately drain the victim's response, which
       lets the victim's teardown finish within milliseconds. The waiter therefore
       wakes with the limit satisfied and a client that is already gone — the exact
       ordering the recheck exists for.
    4. The waiter must not produce a `QueryStart` entry.

    The test runs on `node_slow_liveness_poll`, whose
    `admission_queue_alive_check_interval_ms` is 10 seconds. Nothing else wakes the
    waiter between the half-close and the victim's teardown, so the in-loop liveness
    poll — which pre-dates this recheck and would otherwise reject the waiter first,
    with the same message — provably cannot be what ends the wait.
    """
    prefix = uuid.uuid4().hex[:8]
    victim_id = f"seclimit_victim_{prefix}"
    waiter_id = f"seclimit_waiter_{prefix}"

    victim_sock = None
    waiter_sock = None
    try:
        # A couple of megabytes of response, buffered server-side and only written out
        # at query finish, so a client that stops reading pins the query in its
        # teardown. Kept small on purpose: once we do start reading, the write must
        # complete — and the victim leave the process list — in milliseconds.
        victim_params = urllib.parse.urlencode({
            "query": "SELECT repeat('a', 999) FROM numbers(2000) FORMAT TSV",
            "wait_end_of_query": "1",
            "query_id": victim_id,
            "queue_max_wait_ms": "60000",
        })
        victim_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # A small receive buffer keeps the in-flight window tiny, so the server blocks
        # on the response after we stop reading instead of buffering it all in the kernel.
        victim_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        victim_sock.settimeout(60)
        victim_sock.connect((node_slow_liveness_poll.ip_address, 8123))
        victim_sock.sendall((
            f"GET /?{victim_params} HTTP/1.1\r\n"
            f"Host: {node_slow_liveness_poll.ip_address}\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode())

        # The first response bytes appear only once the query has finished and released
        # its admission slot, i.e. exactly when the early-release teardown window opens.
        assert victim_sock.recv(4096), "the victim query produced no response"
        # ... and it is still in the process list, so it still counts towards the limit.
        assert node_slow_liveness_poll.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{victim_id}'"
        ).strip() == "1", "the victim query left the process list before the waiter was set up"

        waiter_params = urllib.parse.urlencode({
            "query": "SELECT 1",
            "max_concurrent_queries_for_all_users": "1",
            "query_id": waiter_id,
            "queue_max_wait_ms": "60000",
        })
        waiter_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        waiter_sock.settimeout(60)
        waiter_sock.connect((node_slow_liveness_poll.ip_address, 8123))
        waiter_sock.sendall((
            f"GET /?{waiter_params} HTTP/1.1\r\n"
            f"Host: {node_slow_liveness_poll.ip_address}\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode())

        # Let the waiter reach the secondary-limit wait. It must not be closed earlier:
        # a disconnect noticed by the in-loop liveness poll would exercise the check that
        # already existed rather than the post-wakeup one.
        wait_for_concurrency_limit_waiting(node_slow_liveness_poll, 1)

        # Half-close the waiter, then immediately let the victim go by draining the
        # rest of its response. The victim's `ProcessListEntry` is destroyed — and
        # `query_finished` broadcast — within milliseconds, far inside the 500 ms
        # liveness poll interval, so the waiter wakes with the limit satisfied and a
        # client that is already gone: only the post-wakeup recheck can catch it.
        waiter_sock.shutdown(socket.SHUT_WR)
        victim_sock.settimeout(30)
        while victim_sock.recv(1 << 20):
            pass

        # The waiter is not in `system.processes` while it waits, so wait for it to leave the wait.
        wait_for_concurrency_limit_waiting(node_slow_liveness_poll, 0)
        # It is cancelled, so its response is an exception (the read side of the socket is still open).
        response = b""
        while chunk := waiter_sock.recv(1 << 16):
            response += chunk
        assert b"client disconnected while waiting at a secondary limit" in response, response
        wait_for_query_finish(node_slow_liveness_poll, waiter_id)
        node_slow_liveness_poll.query("SYSTEM FLUSH LOGS")
        started = node_slow_liveness_poll.query(
            f"SELECT count() FROM system.query_log "
            f"WHERE query_id = '{waiter_id}' AND type = 'QueryStart'"
        ).strip()
        assert started == "0", (
            f"the disconnected waiter was admitted at the secondary limit "
            f"(QueryStart count: {started}); the post-wakeup liveness check is missing"
        )
    finally:
        if victim_sock is not None:
            victim_sock.close()
        if waiter_sock is not None:
            waiter_sock.close()
        node_slow_liveness_poll.query(f"KILL QUERY WHERE query_id = '{victim_id}' SYNC SETTINGS kill_throw_if_noop = false")


def test_limits_rechecked_after_secondary_limit_wait(started_cluster):
    """
    A query that waits at one concurrency limit releases the `ProcessList` mutex,
    so a limit it checked before that wait may be exceeded by the time the wait
    ends. All limits must be checked again before the query registers.

    Scenario (runtime config: max_concurrent_queries = 4,
    max_concurrent_select_queries = 1):
    1. Two long `INSERT` queries run.
    2. A `SELECT` A (`max_concurrent_queries_for_all_users = 2`,
       `queue_max_wait_ms = 60000`) passes the select-kind check (no `SELECT` is
       running) and waits at the full all-users limit.
    3. A long `SELECT` B (no all-users limit) starts and fills the select-kind limit.
    4. Both inserts are killed. A now satisfies the all-users limit, but it must be
       rejected by the select-kind limit instead of running next to B.

    The test waits for A to reach the all-users wait before it starts B, so A
    passes the select-kind check before B fills that limit.
    """
    prefix = uuid.uuid4().hex[:8]
    insert_ids = [f"recheck_insert_{prefix}_{i}" for i in range(2)]
    a_id = f"recheck_a_{prefix}"
    b_id = f"recheck_b_{prefix}"
    table = f"recheck_sink_{prefix}"

    node.query(f"CREATE TABLE default.{table} (x UInt8) ENGINE = Null")
    node.replace_in_config(
        SERVER_CONFIG_PATH,
        "<max_concurrent_queries>[0-9]*</max_concurrent_queries>",
        "<max_concurrent_queries>4</max_concurrent_queries>"
        "<max_concurrent_select_queries>1</max_concurrent_select_queries>",
    )
    pool = Pool(4)
    try:
        wait_for_max_concurrent_queries(node, 4)
        # Every `SELECT` issued from here on counts toward the select-kind limit, so the
        # rest of the scenario is observed through the Prometheus endpoint only.
        assert_eq_with_retry(
            node,
            "SELECT value FROM system.server_settings WHERE name = 'max_concurrent_select_queries'",
            "1",
        )

        for qid in insert_ids:
            pool.apply_async(
                node.query,
                (f"INSERT INTO default.{table} SELECT sleep(30)",),
                {
                    "query_id": qid,
                    "settings": {"function_sleep_max_microseconds_per_block": 0},
                },
            )
        for qid in insert_ids:
            wait_for_query_start(node, qid)

        a_future = pool.apply_async(
            node.query_and_get_error,
            ("SELECT 1 FORMAT Null",),
            {
                "query_id": a_id,
                "settings": {
                    "max_concurrent_queries_for_all_users": 2,
                    "queue_max_wait_ms": 60000,
                },
            },
        )
        # Let A reach the all-users limit before B starts, so that the select-kind limit is
        # exceeded only after A has checked it.
        wait_for_concurrency_limit_waiting(node, 1)
        assert not a_future.ready(), f"A finished before the inserts were killed: {a_future.get()}"

        pool.apply_async(
            node.query,
            ("SELECT sleep(30) FORMAT Null",),
            {
                "query_id": b_id,
                "settings": {"function_sleep_max_microseconds_per_block": 0},
            },
        )
        # The two inserts and B are executing; A is not registered yet.
        start = time.monotonic()
        while get_prometheus_metric(node, "Query") != 3:
            assert time.monotonic() - start < 30, "B did not start"
            time.sleep(0.1)

        for qid in insert_ids:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")

        error = a_future.get(timeout=60)
        assert "Too many simultaneous select queries" in error, error
    finally:
        for qid in insert_ids + [a_id, b_id]:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()

        node.replace_in_config(
            SERVER_CONFIG_PATH,
            "<max_concurrent_select_queries>1</max_concurrent_select_queries>",
            "",
        )
        set_max_concurrent_queries(node, 2)
        wait_for_max_concurrent_queries(node, 2)
        node.query(f"DROP TABLE IF EXISTS default.{table}")


def test_async_backup_keeps_admission_slot(started_cluster):
    """
    `BACKUP ... ASYNC` returns as soon as the backup is started, but `BackupsWorker`
    keeps the query's `ProcessListEntry` until the backup completes. The admission
    slot must stay occupied for that time as well, otherwise repeated asynchronous
    submissions bypass `max_concurrent_queries`.

    The backup is throttled by `max_backup_bandwidth` so that it keeps running for
    much longer than the test needs. With the backup and one blocker running, a third
    query must wait in the admission queue (`max_concurrent_queries` is 2).
    """
    prefix = uuid.uuid4().hex[:8]
    table = f"async_backup_{prefix}"
    backup_query_id = f"async_backup_query_{prefix}"
    blocker_id = f"async_backup_blocker_{prefix}"
    waiter_id = f"async_backup_waiter_{prefix}"

    node.query(f"CREATE TABLE default.{table} (x UInt64, s String) ENGINE = MergeTree ORDER BY x")
    # About 4 MB of incompressible data: with 100 KB/s the backup takes ~40 s.
    node.query(f"INSERT INTO default.{table} SELECT number, randomString(1000) FROM numbers(4000)")

    pool = Pool(4)
    try:
        node.query(
            f"BACKUP TABLE default.{table} TO Memory('{table}') ASYNC FORMAT Null",
            settings={"max_backup_bandwidth": 100000},
            query_id=backup_query_id,
        )
        # The `BACKUP` query has returned, but its process list entry (and slot) is kept by the backup.
        assert node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{backup_query_id}'"
        ).strip() == "1"

        pool.apply_async(
            node.query,
            ("SELECT sleep(30) FORMAT Null",),
            {
                "query_id": blocker_id,
                "settings": {
                    "function_sleep_max_microseconds_per_block": 0,
                    "queue_max_wait_ms": 60000,
                },
            },
        )
        wait_for_query_start(node, blocker_id)

        waiter = pool.apply_async(
            node.query,
            ("SELECT 1 FORMAT Null",),
            {"query_id": waiter_id, "settings": {"queue_max_wait_ms": 60000}},
        )
        # Both slots are held (the backup and the blocker), so the waiter must queue.
        wait_for_queue_length(node, 1, timeout=10)
        assert not waiter.ready()
        assert node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{backup_query_id}'"
        ).strip() == "1", "the backup finished too early for the check to be meaningful"

        # Freeing the blocker's slot admits the waiter.
        node.query(f"KILL QUERY WHERE query_id = '{blocker_id}' SYNC SETTINGS kill_throw_if_noop = false")
        waiter.get(timeout=60)
    finally:
        for qid in [blocker_id, waiter_id, backup_query_id]:
            node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        wait_for_queue_length(node, 0)
        node.query(f"DROP TABLE IF EXISTS default.{table}")


def test_stateless_task_cancel_while_waiting_in_queue(started_cluster):
    """
    A fragment of a `make_distributed_plan` query is inserted into the worker's
    process list by `StatelessTaskExecutor` without a client connection. When the
    coordinator cancels the query, `cancelTask` only sets the task's cancellation
    flag, so the admission wait must observe that flag: otherwise the cancelled
    fragment keeps its worker thread and queue entry until it is admitted.

    The worker has a single query slot, occupied by a blocker; the fragments of
    the distributed query queue behind it. After `KILL QUERY` on the coordinator
    the queue must drain while the blocker is still running.
    """
    prefix = uuid.uuid4().hex[:8]
    table = f"stateless_task_{prefix}"
    blocker_id = f"stateless_task_blocker_{prefix}"
    initiator_id = f"stateless_task_initiator_{prefix}"

    # Worker tasks resolve the table in the worker's own catalog.
    for n in [worker_coordinator, stateless_worker]:
        n.query(f"CREATE TABLE default.{table} (id UInt64) ENGINE = MergeTree ORDER BY id")
        n.query(f"INSERT INTO default.{table} SELECT number FROM numbers(100000)")

    pool = Pool(4)
    try:
        pool.apply_async(
            stateless_worker.query,
            ("SELECT sleep(30) FORMAT Null",),
            {
                "query_id": blocker_id,
                "settings": {
                    "function_sleep_max_microseconds_per_block": 0,
                    "queue_max_wait_ms": 60000,
                },
            },
        )
        wait_for_query_start(stateless_worker, blocker_id)

        initiator = pool.apply_async(
            worker_coordinator.query,
            (f"SELECT sum(id) FROM default.{table} FORMAT Null",),
            {
                "query_id": initiator_id,
                "settings": {
                    "make_distributed_plan": 1,
                    "enable_parallel_replicas": 0,
                    "distributed_plan_default_reader_bucket_count": 2,
                    "distributed_plan_max_rows_to_broadcast": 0,
                    "queue_max_wait_ms": 60000,
                    "max_execution_time": 0,
                },
            },
        )

        # Wait until at least one fragment is parked in the worker's admission queue.
        start = time.monotonic()
        while get_prometheus_metric(stateless_worker, "QueryAdmissionQueueLength") == 0:
            assert time.monotonic() - start < 30, "no fragment entered the admission queue of the worker"
            assert not initiator.ready(), "the distributed query finished without queueing on the worker"
            time.sleep(0.1)

        worker_coordinator.query(
            f"KILL QUERY WHERE query_id = '{initiator_id}' ASYNC SETTINGS kill_throw_if_noop = false"
        )

        # The cancelled fragments must leave the queue while the blocker still holds the slot.
        wait_for_queue_length(stateless_worker, 0, timeout=DISCONNECT_DETECTION_TIMEOUT)
        assert stateless_worker.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{blocker_id}'"
        ).strip() == "1", "the blocker finished before the queue drained, so the fragments may have been admitted"
    finally:
        stateless_worker.query(f"KILL QUERY WHERE query_id = '{blocker_id}' SYNC SETTINGS kill_throw_if_noop = false")
        worker_coordinator.query(f"KILL QUERY WHERE query_id = '{initiator_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()
        wait_for_queue_length(stateless_worker, 0)
        for n in [worker_coordinator, stateless_worker]:
            n.query(f"DROP TABLE IF EXISTS default.{table}")


def occupy_both_slots(pool, prefix):
    """Start two `sleep(30)` blockers holding both admission slots of `node`, and wait until they run."""
    blocker_ids = [f"cancel_blocker_{prefix}_{i}" for i in range(2)]

    def run_blocker(qid):
        node.query(
            "SELECT sleep(30) FORMAT Null",
            settings={"function_sleep_max_microseconds_per_block": 0, "queue_max_wait_ms": 60000},
            query_id=qid,
            ignore_error=True,
        )

    for qid in blocker_ids:
        pool.apply_async(run_blocker, (qid,))
    for qid in blocker_ids:
        wait_for_query_start(node, qid)
    return blocker_ids


def kill_blockers(blocker_ids):
    for qid in blocker_ids:
        node.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC SETTINGS kill_throw_if_noop = false")


def assert_marker_query_never_started(marker):
    """Like `assert_query_never_started`, for protocols that do not let the client choose the query ID."""
    node.query("SYSTEM FLUSH LOGS query_log")
    started = node.query(
        f"SELECT count() FROM system.query_log WHERE query LIKE '%{marker}%' "
        f"AND query NOT LIKE '%query_log%' AND type = 'QueryStart'"
    ).strip()
    assert started == "0", f"the cancelled waiter with {marker} was admitted and started"


def create_protocol_user(name):
    node.query(f"DROP USER IF EXISTS {name}")
    node.query(f"CREATE USER {name} IDENTIFIED WITH plaintext_password BY 'pw'")
    node.query(f"GRANT SELECT ON *.* TO {name}")


@pytest.mark.parametrize("proto_caps", ["notchunked", "send_chunked"])
def test_native_cancel_while_waiting_in_queue(started_cluster, proto_caps):
    """
    A native client that cancels its queued query (Ctrl+C sends `Cancel` without closing the
    connection) must have it removed from the admission queue while the blockers are still
    running, even though the `Cancel` packet follows the external-tables terminator in the input.
    With the chunked protocol, the terminator and `Cancel` come in their own chunks after the chunk
    of the query.
    """
    prefix = uuid.uuid4().hex[:8]
    waiter_id = f"native_cancel_waiter_{prefix}"
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    try:
        node.exec_in_container(
            [
                "bash",
                "-c",
                f"clickhouse client --query_id {waiter_id} --proto_caps {proto_caps} --queue_max_wait_ms 30000 -q 'SELECT 1' >/dev/null 2>&1",
            ],
            detach=True,
        )
        wait_for_queue_length(node, 1)

        # `clickhouse-client` sends `Cancel` on SIGINT and then waits for the server to reply. The pattern is
        # anchored, so that it does not match the `bash -c` wrappers, whose command lines contain it as well.
        node.exec_in_container(["bash", "-c", f"pkill -INT -f '^clickhouse client --query_id {waiter_id}'"])

        assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_id)
    finally:
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_query_never_started(node, waiter_id)
    assert node.query(
        f"SELECT exception_code FROM system.query_log WHERE query_id = '{waiter_id}' AND type = 'ExceptionBeforeStart'"
    ).strip() == "735"  # QUERY_WAS_CANCELLED_BY_CLIENT


class FragmentingProxy:
    """
    Forwards one native connection to `node`. Each segment sent by the client is forwarded without
    its last byte at first, and the last byte follows after `hold` seconds, so that the server sees
    every packet (in particular, the terminator of the external tables) in two fragments.
    """

    def __init__(self, hold):
        self.hold = hold
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        client, _ = self.listener.accept()
        upstream = socket.create_connection((node.ip_address, 9000))
        upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def forward_responses():
            while data := upstream.recv(65536):
                client.sendall(data)
            client.close()

        threading.Thread(target=forward_responses, daemon=True).start()
        while data := client.recv(65536):
            if len(data) > 1:
                upstream.sendall(data[:-1])
                time.sleep(self.hold)
            upstream.sendall(data[-1:])
        upstream.shutdown(socket.SHUT_WR)

    def close(self):
        self.listener.close()


def test_native_cancel_after_fragmented_terminator_while_waiting_in_queue(started_cluster):
    """
    Like `test_native_cancel_while_waiting_in_queue`, but the external-tables terminator arrives in
    two fragments with several liveness polls between them. The poll must keep the first fragment
    and append the rest when it arrives, to notice the `Cancel` that follows.
    """
    prefix = uuid.uuid4().hex[:8]
    waiter_id = f"native_fragmented_cancel_waiter_{prefix}"
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    # Three liveness polls (`admission_queue_alive_check_interval_ms` is 500) between the fragments.
    proxy = FragmentingProxy(hold=1.5)
    waiter = None
    try:
        command = Client("127.0.0.1", proxy.port, command=cluster.client_bin_path).command
        waiter = subprocess.Popen(
            command + ["--query_id", waiter_id, "--queue_max_wait_ms", "30000", "-q", "SELECT 1"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_for_queue_length(node, 1)
        # Let the last fragment of the terminator arrive and the liveness poll consume it.
        time.sleep(2 * proxy.hold)
        waiter.send_signal(signal.SIGINT)

        assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_id)
    finally:
        if waiter is not None:
            waiter.kill()
            waiter.wait()
        proxy.close()
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_query_never_started(node, waiter_id)
    assert node.query(
        f"SELECT exception_code FROM system.query_log WHERE query_id = '{waiter_id}' AND type = 'ExceptionBeforeStart'"
    ).strip() == "735"  # QUERY_WAS_CANCELLED_BY_CLIENT


def test_native_cancel_before_external_tables_while_waiting_in_queue(started_cluster):
    """
    A native client may send `Cancel` right after the query, without the external-tables
    terminator. `clickhouse-client` does so for an `INSERT` with `--external`: sending the external
    tables fails after the query is sent, and the cleanup sends `Cancel` and waits for the reply.
    The queued query must notice that `Cancel` while the blockers are still running.
    """
    prefix = uuid.uuid4().hex[:8]
    waiter_id = f"native_cancel_before_terminator_waiter_{prefix}"
    table = f"aq_cancel_before_terminator_{prefix}"
    node.query(f"CREATE TABLE default.{table} (x UInt8) ENGINE = Memory")
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    waiter = None
    try:
        command = Client(node.ip_address, 9000, command=cluster.client_bin_path).command
        # The data must come from stdin rather than be inlined in the query (`VALUES (1)`): only then
        # the client goes through `processInsertQuery`, which sends the query before the external
        # tables. With inlined data, it fails before anything is sent to the server.
        data_read, data_write = os.pipe()
        os.write(data_write, b"1\n")
        os.close(data_write)
        try:
            waiter = subprocess.Popen(
                command
                + [
                    "--query_id", waiter_id,
                    "--queue_max_wait_ms", "30000",
                    "--external", "--file=/dev/null", "--name=ext", "--format=TSV", "--structure=x UInt8",
                    "-q", f"INSERT INTO default.{table} FORMAT TSV",
                ],
                stdin=data_read,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        finally:
            os.close(data_read)
        # The client exits only after the server replies to `Cancel`.
        waiter.wait(timeout=DISCONNECT_DETECTION_TIMEOUT)
        assert_abandoned_waiter_was_cancelled(node, blocker_ids, waiter_id)
    finally:
        if waiter is not None and waiter.poll() is None:
            waiter.kill()
            waiter.wait()
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_query_never_started(node, waiter_id)
    assert node.query(
        f"SELECT exception_code FROM system.query_log WHERE query_id = '{waiter_id}' AND type = 'ExceptionBeforeStart'"
    ).strip() == "735"  # QUERY_WAS_CANCELLED_BY_CLIENT
    assert node.query(f"SELECT count() FROM default.{table}").strip() == "0"
    node.query(f"DROP TABLE default.{table}")


def test_shutdown_cancels_queued_queries(started_cluster):
    """
    The bulk cancellation at shutdown (`ProcessList::killAllQueries`) must cancel the queued queries
    as well. Otherwise a queued query receives the slot released by a cancelled blocker and runs
    during the shutdown.
    """
    prefix = uuid.uuid4().hex[:8]
    waiter_id = f"shutdown_waiter_{prefix}"
    # `stop_clickhouse` checks the build options with a query (and caches the result), which would
    # otherwise wait for admission behind the blockers and delay the shutdown until they finish.
    node._built_with_llvm_coverage = node.is_built_with_llvm_coverage()
    # Likewise, a graceful `stop_clickhouse` first flushes the logs for the CI logs export with a
    # query, which would wait for admission behind the blockers until they finish, and then the
    # waiter would be admitted before the shutdown even begins. Flush them now and skip that flush.
    # Replace the whole function rather than clearing one attribute of the instance: the export
    # can have several destinations, each with its own list of tables on the instance.
    ci_logs_export.flush_before_shutdown(node)
    flush_before_shutdown = ci_logs_export.flush_before_shutdown
    pool = Pool(4)

    def run_waiter():
        node.http_query(
            "SELECT sleep(3) FORMAT Null",
            params={"query_id": waiter_id, "queue_max_wait_ms": 60000, "function_sleep_max_microseconds_per_block": 0},
            timeout=60,
        )

    stop_attempted = False
    # Restore the flush on every path, including a failure of the setup below, so that the later
    # shutdowns of this test process flush the logs again.
    ci_logs_export.flush_before_shutdown = lambda instance: None
    try:
        occupy_both_slots(pool, prefix)
        pool.apply_async(run_waiter)
        wait_for_queue_length(node, 1)
        stop_attempted = True
        node.stop_clickhouse()
    finally:
        ci_logs_export.flush_before_shutdown = flush_before_shutdown
        if stop_attempted:
            node.start_clickhouse()
        else:
            kill_blockers([f"cancel_blocker_{prefix}_{i}" for i in range(2)])
            node.query(f"KILL QUERY WHERE query_id = '{waiter_id}' SYNC SETTINGS kill_throw_if_noop = false")
        pool.close()
        pool.join()

    assert_query_never_started(node, waiter_id)


def test_postgresql_cancel_request_while_waiting_in_queue(started_cluster):
    """
    A PostgreSQL `CancelRequest` must reach a statement that is still waiting for admission (it is
    not registered in the process list yet), and the statement must not run once a slot frees up.
    """
    import psycopg2

    create_protocol_user("aq_pg_user")
    prefix = uuid.uuid4().hex[:8]
    marker = f"pg_cancel_marker_{prefix}"
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    conn = psycopg2.connect(
        host=node.ip_address, port=5433, user="aq_pg_user", password="pw", database="default"
    )
    try:
        result = {}

        def run_waiter():
            try:
                with conn.cursor() as cursor:
                    cursor.execute(f"SELECT '{marker}'")
                    result["rows"] = cursor.fetchall()
            except Exception as e:
                result["error"] = str(e)

        waiter = threading.Thread(target=run_waiter)
        waiter.start()
        wait_for_queue_length(node, 1)

        conn.cancel()

        wait_for_queue_length(node, 0, timeout=DISCONNECT_DETECTION_TIMEOUT)
        waiter.join(timeout=DISCONNECT_DETECTION_TIMEOUT)
        assert not waiter.is_alive()
        assert "cancelled while waiting for admission" in result.get("error", ""), result
        blocker_list = ", ".join(f"'{qid}'" for qid in blocker_ids)
        assert node.query(
            f"SELECT count() FROM system.processes WHERE query_id IN ({blocker_list})"
        ).strip() == "2", "blockers finished before the queue drained"
    finally:
        conn.close()
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_marker_query_never_started(marker)


def test_mysql_kill_query_while_waiting_in_queue(started_cluster):
    """
    MySQL `KILL QUERY <connection_id>` must cancel the query of that connection while it is still
    waiting for admission (it is not in `system.processes` yet), and report success. Another user
    may cancel it only with the `KILL QUERY` privilege.
    """
    import pymysql

    create_protocol_user("aq_mysql_user")
    create_protocol_user("aq_mysql_other_user")
    create_protocol_user("aq_mysql_killer_user")
    node.query("GRANT KILL QUERY ON *.* TO aq_mysql_killer_user")
    prefix = uuid.uuid4().hex[:8]
    marker = f"mysql_kill_marker_{prefix}"
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    victim = pymysql.connect(host=node.ip_address, port=9004, user="aq_mysql_user", password="pw")
    other = pymysql.connect(host=node.ip_address, port=9004, user="aq_mysql_other_user", password="pw")
    other_killer = pymysql.connect(host=node.ip_address, port=9004, user="aq_mysql_killer_user", password="pw")
    try:
        result = {}

        def run_waiter():
            try:
                with victim.cursor() as cursor:
                    cursor.execute(f"SELECT '{marker}'")
                    result["rows"] = cursor.fetchall()
            except Exception as e:
                result["error"] = str(e)

        waiter = threading.Thread(target=run_waiter)
        waiter.start()
        wait_for_queue_length(node, 1)

        # Another user without the `KILL QUERY` privilege must not cancel the waiter. The cancellation is
        # synchronous, so the waiter must still be queued right after the statement.
        with other.cursor() as cursor:
            try:
                cursor.execute(f"KILL QUERY {victim.thread_id()}")
            except pymysql.err.MySQLError:
                pass
        assert get_prometheus_metric(node, "QueryAdmissionQueueLength") == 1
        assert waiter.is_alive() and not result, result

        with other_killer.cursor() as cursor:
            # `KILL QUERY` is not subject to the admission limit; it must not fail with `NOTHING_TO_KILL`.
            cursor.execute(f"KILL QUERY {victim.thread_id()}")

        wait_for_queue_length(node, 0, timeout=DISCONNECT_DETECTION_TIMEOUT)
        waiter.join(timeout=DISCONNECT_DETECTION_TIMEOUT)
        assert not waiter.is_alive()
        assert "cancelled while waiting for admission" in result.get("error", ""), result
        blocker_list = ", ".join(f"'{qid}'" for qid in blocker_ids)
        assert node.query(
            f"SELECT count() FROM system.processes WHERE query_id IN ({blocker_list})"
        ).strip() == "2", "blockers finished before the queue drained"
    finally:
        victim.close()
        other.close()
        other_killer.close()
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_marker_query_never_started(marker)


def test_mysql_disconnect_during_statement_prepare_while_waiting_in_queue(started_cluster):
    """
    `COM_STMT_PREPARE` builds the query to describe its result, so it waits for admission like
    `COM_QUERY`. If the client disconnects meanwhile, the queued query must be cancelled while the
    blockers are still running, instead of waiting for admission or the queue deadline.
    """
    import pymysql
    from pymysql.constants import COMMAND

    create_protocol_user("aq_mysql_prepare_user")
    prefix = uuid.uuid4().hex[:8]
    marker = f"mysql_prepare_marker_{prefix}"
    pool = Pool(4)
    blocker_ids = occupy_both_slots(pool, prefix)
    conn = pymysql.connect(host=node.ip_address, port=9004, user="aq_mysql_prepare_user", password="pw")
    try:
        # Send `COM_STMT_PREPARE` without waiting for the reply: pymysql has no server-side prepared statements.
        conn._execute_command(COMMAND.COM_STMT_PREPARE, f"SELECT '{marker}'")
        wait_for_queue_length(node, 1)

        conn._sock.shutdown(socket.SHUT_RDWR)
        conn._sock.close()

        assert_abandoned_waiter_was_cancelled(node, blocker_ids, marker)
    finally:
        kill_blockers(blocker_ids)
        pool.close()
        pool.join()

    assert_marker_query_never_started(marker)
