"""
`send_logs_level` for `make_distributed_plan=1` queries: log lines produced by
stateless-worker tasks must be forwarded to the initiator and reach the client.

https://github.com/ClickHouse/ClickHouse/issues/109452
"""

import re
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.d/stateless_worker.xml"],
    stay_alive=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.d/stateless_worker.xml"],
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # Identical data on both nodes: worker tasks resolve the table in their own
        # catalog, so the reader buckets must partition the same content on any node.
        for node in [node1, node2]:
            node.query(
                "CREATE TABLE IF NOT EXISTS t_worker_logs (id UInt64) "
                "ENGINE = MergeTree ORDER BY id"
            )
            node.query(
                "INSERT INTO t_worker_logs SELECT number FROM numbers(1000000)"
            )
        yield cluster
    finally:
        cluster.shutdown()


DISTRIBUTED_SETTINGS = (
    "make_distributed_plan = 1, "
    # The workers hold the tables, so the reads of `MergeTree` tables distribute.
    "distributed_plan_workers_have_local_tables = 1, "
    "enable_parallel_replicas = 0, "
    "distributed_plan_default_shuffle_join_bucket_count = 2, "
    "distributed_plan_default_reader_bucket_count = 2, "
    "distributed_plan_max_rows_to_broadcast = 0"
)
QUERY_LOG_SETTINGS = f"{DISTRIBUTED_SETTINGS}, distributed_plan_forward_worker_query_log = 1"

# A dispatched worker task runs under current_query_id = '<initiator_uuid>::<stage_name>'.
TASK_LOG_LINE = re.compile(r"\{[0-9a-f-]+::stage_[0-9_]+\}")
# node2 is the only worker and the client talks to node1, so a task line prefixed with node2's host
# name was forwarded from the remote worker through the coordinator.
WORKER_TASK_LOG_LINE = re.compile(r"\[node2\] [^\n]*\{[0-9a-f-]+::stage_[0-9_]+\}")
WORKER_TASK_ERROR_LINE = re.compile(r"\[node2\] [^\n]*\{[0-9a-f-]+::stage_[0-9_]+\} <Error>")
# Reported to the client when a worker's forwarding buffer overflows and drops log lines.
DROPPED_LOGS_LINE = re.compile(r"(\d+) worker log line\(s\) were dropped on .* forwarding buffer was full")


def run_query_capturing_logs(query, send_logs_level="trace"):
    """Logs requested with send_logs_level go to the client's stderr; capture both
    streams. `|| true` keeps a failing query (expected in the exception test) from
    failing the container exec itself. Pass send_logs_level=None to omit the flag
    entirely and exercise the default (no log forwarding)."""
    level_arg = f"--send_logs_level={send_logs_level} " if send_logs_level else ""
    return node1.exec_in_container(
        [
            "bash",
            "-c",
            f'clickhouse client {level_arg}--query "{query}" 2>&1 || true',
        ]
    )


def test_worker_logs_reach_client(started_cluster):
    out = run_query_capturing_logs(
        f"SELECT sum(id) FROM t_worker_logs SETTINGS {DISTRIBUTED_SETTINGS}"
    )
    assert "499999500000" in out, (
        "query did not return the expected result; test setup problem, "
        "not a log-forwarding failure: " + out[-2000:]
    )
    assert WORKER_TASK_LOG_LINE.search(out), (
        "no log line from a task on the worker node2 reached the client: " + out[-2000:]
    )


def test_worker_exception_context_reaches_client(started_cluster):
    out = run_query_capturing_logs(
        "SELECT sum(id + throwIf(id = 999999, 'boom on worker')) FROM t_worker_logs "
        f"SETTINGS {DISTRIBUTED_SETTINGS}"
    )
    assert "boom on worker" in out
    assert WORKER_TASK_ERROR_LINE.search(out), (
        "worker exception context was not forwarded to the client: " + out[-2000:]
    )


def test_worker_log_drops_reported_to_client(started_cluster):
    """With a tiny forwarding buffer, a chatty worker task overflows it between status polls.
    The dropped lines must be counted and reported to the client, not silently lost."""
    out = run_query_capturing_logs(
        "SELECT sum(id) FROM t_worker_logs "
        f"SETTINGS {DISTRIBUTED_SETTINGS}, distributed_plan_max_buffered_log_rows = 1"
    )
    assert "499999500000" in out, (
        "query did not return the expected result; test setup problem: " + out[-2000:]
    )
    dropped = sum(int(count) for count in DROPPED_LOGS_LINE.findall(out))
    assert dropped > 0, (
        "worker log drops were not reported to the client: " + out[-2000:]
    )


def test_no_logs_forwarded_without_send_logs_level(started_cluster):
    """With send_logs_level=none the worker attaches no logs queue, so no task logs reach the client."""
    out = run_query_capturing_logs(
        f"SELECT sum(id) FROM t_worker_logs SETTINGS {DISTRIBUTED_SETTINGS}",
        send_logs_level="none",
    )
    assert "499999500000" in out, (
        "query did not return the expected result; test setup problem: " + out[-2000:]
    )
    assert not TASK_LOG_LINE.search(out), (
        "worker task logs were forwarded although send_logs_level was not set: " + out[-2000:]
    )


def run_query(query_id, query, settings):
    """Runs a query on the coordinator node1 and flushes its query log."""
    node1.query(f"{query} SETTINGS {settings}", query_id=query_id)
    node1.query("SYSTEM FLUSH LOGS query_log")


def task_rows(query_id):
    """The rows of `system.query_log` of the tasks of a distributed query on the coordinator: (task, type, hostname, read_rows, exception_code)."""
    return node1.query(
        f"""
        SELECT splitByString('::', query_id)[2] AS task, type, hostname, read_rows, exception_code
        FROM system.query_log
        WHERE initial_query_id = '{query_id}' AND is_initial_query = 0
        ORDER BY task, type
        """
    )


def test_worker_query_log_reaches_coordinator(started_cluster):
    """The rows of `system.query_log` of the tasks on the worker node2 are added to the coordinator's
    `system.query_log`, with the worker's hostname, and match the rows of the same query executed locally."""
    query = "SELECT sum(id) FROM t_worker_logs"
    workers_query_id = f"qlog_workers_{uuid.uuid4().hex}"
    local_query_id = f"qlog_local_{uuid.uuid4().hex}"
    run_query(workers_query_id, query, QUERY_LOG_SETTINGS)
    run_query(local_query_id, query, f"{QUERY_LOG_SETTINGS}, distributed_plan_execute_locally = 1")

    worker_hostname = node2.query("SELECT FQDN()").strip()
    rows = [line.split("\t") for line in task_rows(workers_query_id).splitlines()]
    assert rows, "no task row reached the coordinator"
    # Every task, `main` included, runs on the only worker node2.
    assert {row[2] for row in rows} == {worker_hostname}, rows

    # Each task has a start row and a finish row.
    types_by_task = {}
    for task, type_, _, _, _ in rows:
        types_by_task.setdefault(task, []).append(type_)
    assert all(sorted(types) == ["QueryFinish", "QueryStart"] for types in types_by_task.values()), types_by_task

    # Same tasks, rows and counters as with local execution, apart from the host.
    def without_host(text):
        return [(task, type_, read_rows, code) for task, type_, _, read_rows, code in (line.split("\t") for line in text.splitlines())]

    assert without_host(task_rows(workers_query_id)) == without_host(task_rows(local_query_id))

    # The forwarded rows are the rows the worker logged itself, in every column, `ProfileEvents` included.
    node2.query("SYSTEM FLUSH LOGS query_log")
    worker_task_rows = (
        "SELECT * FROM system.query_log "
        f"WHERE initial_query_id = '{workers_query_id}' AND is_initial_query = 0 ORDER BY query_id, type"
    )
    assert node1.query(worker_task_rows) == node2.query(worker_task_rows)
    assert int(node1.query(
        "SELECT countIf(empty(ProfileEvents)) FROM system.query_log "
        f"WHERE initial_query_id = '{workers_query_id}' AND is_initial_query = 0 AND type = 'QueryFinish'"
    )) == 0

    # The coordinator's own row is counted the same way with and without workers.
    initial_read_rows = node1.query(
        "SELECT query_id, read_rows FROM system.query_log "
        f"WHERE query_id IN ('{workers_query_id}', '{local_query_id}') AND type = 'QueryFinish' ORDER BY query_id"
    ).splitlines()
    assert len(initial_read_rows) == 2, initial_read_rows
    assert initial_read_rows[0].split("\t")[1] == initial_read_rows[1].split("\t")[1], initial_read_rows


def test_worker_query_log_of_failed_task(started_cluster):
    """A task that fails on the worker has its `ExceptionWhileProcessing` row on the coordinator. The rows come with the
    final status of the task, which the teardown of the query waits for before the query returns its error."""
    query_id = f"qlog_failed_{uuid.uuid4().hex}"
    error = node1.query_and_get_error(
        "SELECT sum(id + throwIf(id = 999999, 'boom on worker')) FROM t_worker_logs "
        f"SETTINGS {QUERY_LOG_SETTINGS}",
        query_id=query_id,
    )
    assert "boom on worker" in error
    node1.query("SYSTEM FLUSH LOGS query_log")

    worker_hostname = node2.query("SELECT FQDN()").strip()
    failed = node1.query(
        f"""
        SELECT count() FROM system.query_log
        WHERE initial_query_id = '{query_id}' AND is_initial_query = 0 AND type = 'ExceptionWhileProcessing'
            AND hostname = '{worker_hostname}' AND exception LIKE '%boom on worker%'
        """
    ).strip()
    assert int(failed) >= 1, task_rows(query_id)


def test_worker_query_log_not_forwarded_when_disabled(started_cluster):
    query_id = f"qlog_disabled_{uuid.uuid4().hex}"
    run_query(
        query_id,
        "SELECT sum(id) FROM t_worker_logs",
        f"{DISTRIBUTED_SETTINGS}, distributed_plan_forward_worker_query_log = 0",
    )
    assert task_rows(query_id) == ""
