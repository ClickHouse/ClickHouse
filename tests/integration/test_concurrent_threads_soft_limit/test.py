import threading
import time

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config_default.xml"],
    user_configs=["configs/users.xml"],
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config_defined_50.xml"],
    user_configs=["configs/users.xml"],
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/config_defined_1.xml"],
    user_configs=["configs/users.xml"],
)
node4 = cluster.add_instance(
    "node4",
    main_configs=["configs/config_limit_reached.xml"],
    user_configs=["configs/users.xml"],
    cpu_limit=5
)


def assert_profile_event(node, query_id, profile_event, check):
    assert check(
        int(
            node.query(
                f"select ProfileEvents['{profile_event}'] from system.query_log where current_database = currentDatabase() and query_id = '{query_id}' and type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
            )
        )
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_concurrent_threads_soft_limit_default(started_cluster):
    node1.query(
        "SELECT count(*) FROM numbers_mt(10000000)",
        query_id="test_concurrent_threads_soft_limit_1",
    )
    node1.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node1,
        "test_concurrent_threads_soft_limit_1",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 1,
    )
    assert_profile_event(
        node1,
        "test_concurrent_threads_soft_limit_1",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x == 0,
    )
    assert_profile_event(
        node1,
        "test_concurrent_threads_soft_limit_1",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x >= 1 and x <= 100,
    )
    assert_profile_event(
        node1,
        "test_concurrent_threads_soft_limit_1",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 1,
    )
    assert_profile_event(
        node1,
        "test_concurrent_threads_soft_limit_1",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 0,
    )
    s_count = node1.query(
        "select length(thread_ids) from system.query_log where current_database = currentDatabase() and type = 'QueryFinish' and query_id = 'test_concurrent_threads_soft_limit_1' order by query_start_time_microseconds desc limit 1"
    ).strip()
    count = int(s_count) if s_count else 0
    assert count >= 3 and count <= 102


def test_use_concurrency_control_default(started_cluster):
    node1.query(
        "SELECT count(*) FROM numbers_mt(10000000) SETTINGS use_concurrency_control = 0",
        query_id="test_use_concurrency_control",
    )

    # Concurrency control is not used, all metrics should be zeros
    node1.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node1,
        "test_use_concurrency_control",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 0,
    )
    assert_profile_event(
        node1,
        "test_use_concurrency_control",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x == 0,
    )
    assert_profile_event(
        node1,
        "test_use_concurrency_control",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x == 0,
    )
    assert_profile_event(
        node1,
        "test_use_concurrency_control",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 0,
    )
    assert_profile_event(
        node1,
        "test_use_concurrency_control",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 0,
    )


def test_concurrent_threads_soft_limit_defined_50(started_cluster):
    node2.query(
        "SELECT count(*) FROM numbers_mt(10000000)",
        query_id="test_concurrent_threads_soft_limit_2",
    )
    node2.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node2,
        "test_concurrent_threads_soft_limit_2",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 1,
    )
    assert_profile_event(
        node2,
        "test_concurrent_threads_soft_limit_2",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x >= 49,
    )
    # A slot released when the query finishes can be granted to the same query again, so the total numbers of
    # acquired slots and of threads are bounded by `max_threads`, not by the soft limit.
    assert_profile_event(
        node2,
        "test_concurrent_threads_soft_limit_2",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x >= 1 and x <= 99,
    )
    assert_profile_event(
        node2,
        "test_concurrent_threads_soft_limit_2",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 1,
    )
    assert_profile_event(
        node2,
        "test_concurrent_threads_soft_limit_2",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 1,
    )
    s_count = node2.query(
        "select length(thread_ids) from system.query_log where current_database = currentDatabase() and type = 'QueryFinish' and query_id = 'test_concurrent_threads_soft_limit_2' order by query_start_time_microseconds desc limit 1"
    ).strip()
    count = int(s_count) if s_count else 0
    assert count >= 3 and count <= 102


def test_use_concurrency_control_soft_limit_defined_50(started_cluster):
    node2.query(
        "SELECT count(*) FROM numbers_mt(10000000) SETTINGS use_concurrency_control = 0",
        query_id="test_use_concurrency_control_2",
    )
    # Concurrency control is not used, all metrics should be zeros
    node2.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node2,
        "test_use_concurrency_control_2",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 0,
    )
    assert_profile_event(
        node2,
        "test_use_concurrency_control_2",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x == 0,
    )
    assert_profile_event(
        node2,
        "test_use_concurrency_control_2",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x == 0,
    )
    assert_profile_event(
        node2,
        "test_use_concurrency_control_2",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 0,
    )
    assert_profile_event(
        node2,
        "test_use_concurrency_control_2",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 0,
    )


def test_concurrent_threads_soft_limit_defined_1(started_cluster):
    node3.query(
        "SELECT count(*) FROM numbers_mt(10000000)",
        query_id="test_concurrent_threads_soft_limit_3",
    )
    node3.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node3,
        "test_concurrent_threads_soft_limit_3",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 1,
    )
    assert_profile_event(
        node3,
        "test_concurrent_threads_soft_limit_3",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x == 98,
    )
    assert_profile_event(
        node3,
        "test_concurrent_threads_soft_limit_3",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x >= 1 and x <= 99,
    )
    assert_profile_event(
        node3,
        "test_concurrent_threads_soft_limit_3",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 1,
    )
    assert_profile_event(
        node3,
        "test_concurrent_threads_soft_limit_3",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 1,
    )
    s_count = node3.query(
        "select length(thread_ids) from system.query_log where current_database = currentDatabase() and type = 'QueryFinish' and query_id = 'test_concurrent_threads_soft_limit_3' order by query_start_time_microseconds desc limit 1"
    ).strip()
    count = int(s_count) if s_count else 0
    assert count >= 3 and count <= 102


# In config_limit_reached.xml there is concurrent_threads_soft_limit=10
# Background query starts in a separate thread to reach this limit.
# When this limit is reached the foreground query gets less than 6 threads despite the fact that it has settings max_threads=6
def test_concurrent_threads_soft_limit_limit_reached(started_cluster):
    def background_query():
        try:
            node4.query(
                "SELECT count(*) FROM numbers_mt(1e11) settings max_threads=100",
                query_id="background_query",
            )
        except QueryRuntimeException:
            pass

    background_thread = threading.Thread(target=background_query)
    background_thread.start()

    def limit_reached():
        s_count = node4.query(
            "SELECT sum(length(thread_ids)) FROM system.processes"
        ).strip()
        if s_count:
            count = int(s_count)
        else:
            count = 0
        return count >= 11

    while not limit_reached():
        time.sleep(0.1)

    node4.query(
        "SELECT count(*) FROM numbers_mt(10000000) settings max_threads=6",
        query_id="test_concurrent_threads_soft_limit_4",
    )

    node4.query("SYSTEM FLUSH LOGS")
    assert_profile_event(
        node4,
        "test_concurrent_threads_soft_limit_4",
        "ConcurrencyControlSlotsGranted",
        lambda x: x == 1,
    )
    assert_profile_event(
        node4,
        "test_concurrent_threads_soft_limit_4",
        "ConcurrencyControlSlotsDelayed",
        lambda x: x > 0,
    )
    assert_profile_event(
        node4,
        "test_concurrent_threads_soft_limit_4",
        "ConcurrencyControlSlotsAcquired",
        lambda x: x < 5,
    )
    assert_profile_event(
        node4,
        "test_concurrent_threads_soft_limit_4",
        "ConcurrencyControlSlotsAcquiredNonCompeting",
        lambda x: x == 1,
    )
    assert_profile_event(
        node4,
        "test_concurrent_threads_soft_limit_4",
        "ConcurrencyControlQueriesDelayed",
        lambda x: x == 1,
    )
    s_count = node4.query(
        "select length(thread_ids) from system.query_log where current_database = currentDatabase() and type = 'QueryFinish' and query_id = 'test_concurrent_threads_soft_limit_4' order by query_start_time_microseconds desc limit 1"
    ).strip()
    if s_count:
        count = int(s_count)
    else:
        count = 0
    assert count < 6
    node4.query("KILL QUERY WHERE query_id = 'background_query' SYNC")
    background_thread.join()


# A query that starts while the limit is reached gets only its non-competing slot. When the other
# query finishes, the released slots are granted to it and it must start using them, even if its
# pipeline never pushes new tasks to the executor's global queue (each stream is an independent
# chain whose steps are slow, as in object storage scans).
def test_concurrent_threads_soft_limit_upscale_after_release(started_cluster):
    background_id = "background_query_upscale"
    foreground_id = "test_concurrent_threads_soft_limit_5"
    errors = {}

    def run(name, query, query_id):
        try:
            node4.query(query, query_id=query_id)
        except QueryRuntimeException as e:
            errors[name] = e

    def wait_for(condition, what, timeout=60):
        deadline = time.monotonic() + timeout
        while not condition():
            assert time.monotonic() < deadline, f"Timed out waiting for {what}, errors: {errors}"
            time.sleep(0.1)

    def foreground_event(profile_event):
        value = node4.query(
            f"SELECT ProfileEvents['{profile_event}'] FROM system.processes WHERE query_id = '{foreground_id}'"
        ).strip()
        return int(value) if value else None

    background = threading.Thread(
        target=run,
        args=("background", "SELECT count(*) FROM numbers_mt(1e11) SETTINGS max_threads=100", background_id),
    )
    # 8 streams; every step of a stream sleeps 1 s, so a thread that runs only local tasks pushes to the
    # global queue only after more than 20 s. The query runs until it is killed.
    foreground = threading.Thread(
        target=run,
        args=(
            "foreground",
            "SELECT count() FROM numbers_mt(1e9) WHERE NOT ignore(sleepEachRow(0.02)) "
            "SETTINGS max_threads=8, max_block_size=50",
            foreground_id,
        ),
    )
    try:
        background.start()
        wait_for(
            lambda: int(node4.query("SELECT sum(length(thread_ids)) FROM system.processes").strip() or 0) >= 11,
            "the background query to take all slots",
        )

        foreground.start()
        wait_for(lambda: foreground_event("ConcurrencyControlSlotsDelayed"), "the foreground query to wait for slots")

        # Release all competing slots. The foreground query has to start threads for them at the next
        # step (~1 s), long before its threads push to the global queue on their own.
        node4.query(f"KILL QUERY WHERE query_id = '{background_id}' SYNC")
        wait_for(
            lambda: (foreground_event("ConcurrencyControlSlotsAcquired") or 0) >= 4,
            "the foreground query to use the released slots",
            timeout=8,
        )
    finally:
        try:
            node4.query(f"KILL QUERY WHERE query_id IN ('{background_id}', '{foreground_id}') SYNC")
        finally:
            for thread in (background, foreground):
                if thread.ident is not None:
                    thread.join()


# A streaming INSERT that gets only its non-competing slot has a single pipeline thread. This thread has to write
# the rows already received before it waits for the next rows of the client.
# `http_receive_timeout` in `users.xml` is longer than the test waits: rows written because the read failed do not count.
@pytest.mark.parametrize("source", ["plain", "input"])
def test_concurrent_threads_soft_limit_streaming_insert(started_cluster, source):
    table = f"streaming_insert_{source}"
    select = "SELECT x FROM input('x UInt64')" if source == "input" else ""
    background_id = f"background_query_{table}"
    acquired_slots = "SELECT value FROM system.metrics WHERE metric = 'ConcurrencyControlAcquired'"
    send_the_rest = threading.Event()
    responses = []

    def background_query():
        try:
            node4.query("SELECT count(*) FROM numbers_mt(1e13) SETTINGS max_threads=100", query_id=background_id)
        except QueryRuntimeException:
            pass

    def rows():
        yield "".join(f"{x}\n" for x in range(100)).encode()
        send_the_rest.wait()
        yield "".join(f"{x}\n" for x in range(100, 104)).encode()

    # The body is a generator, so it is sent with chunked encoding.
    def streaming_insert():
        params = {
            "query": f"INSERT INTO {table} {select} FORMAT TSV",
            "max_threads": 4,
            "max_insert_threads": 2,
            "max_insert_threads_min_free_memory_per_thread": 0,
            "async_insert": 0,
            "min_insert_block_size_rows": 0,
            "min_insert_block_size_bytes": 0,
            "input_format_connection_handling": 1,
            "input_format_max_block_wait_ms": 500,
        }
        responses.append(node4.http_request("", method="POST", params=params, data=rows()))

    background = threading.Thread(target=background_query)
    foreground = threading.Thread(target=streaming_insert)

    node4.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node4.query(f"CREATE TABLE {table} (x UInt64) ENGINE = MergeTree ORDER BY x")
    try:
        background.start()
        assert_eq_with_retry(node4, acquired_slots, "10", retry_count=120)

        foreground.start()
        assert_eq_with_retry(node4, f"SELECT count() FROM {table}", "100", retry_count=120)

        # The INSERT did not get a slot from the background query.
        assert node4.query(acquired_slots) == "10\n"

        send_the_rest.set()
        foreground.join()
        assert [(response.status_code, response.text) for response in responses] == [(200, "")]
        assert node4.query(f"SELECT count() FROM {table}") == "104\n"
    finally:
        send_the_rest.set()
        try:
            node4.query(f"KILL QUERY WHERE query_id = '{background_id}' SYNC")
        finally:
            for thread in (background, foreground):
                if thread.ident is not None:
                    thread.join()
    node4.query(f"DROP TABLE {table} SYNC")
