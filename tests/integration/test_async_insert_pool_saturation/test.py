from concurrent.futures import ThreadPoolExecutor, TimeoutError
from uuid import uuid4

import pytest

from helpers.client import Client
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/async_insert.xml", "configs/remote_servers.xml"],
    stay_alive=True,
)
node_no_flush = cluster.add_instance(
    "node_no_flush",
    main_configs=["configs/async_insert.xml", "configs/no_flush_on_shutdown.xml"],
    stay_alive=True,
)

FAILPOINT = "async_insert_flush_pause_in_executor"
ADMISSION_FAILPOINT = "async_insert_pause_before_schedule"
SCHEDULE_FAILPOINT = "async_insert_throw_before_schedule"
SETTINGS = {
    "async_insert": 1,
    "wait_for_async_insert": 0,
    "async_insert_max_data_size": 2,
    "async_insert_use_adaptive_busy_timeout": 0,
    "async_insert_busy_timeout_min_ms": 3600000,
    "async_insert_busy_timeout_max_ms": 3600000,
}
DEADLOCK_SETTINGS = {
    "async_insert": 1,
    "wait_for_async_insert": 1,
    "wait_for_async_insert_timeout": 5,
    "async_insert_use_adaptive_busy_timeout": 0,
    "async_insert_busy_timeout_min_ms": 50,
    "async_insert_busy_timeout_max_ms": 50,
}


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


def metric(name):
    return int(node.query(f"SELECT value FROM system.metrics WHERE metric = '{name}'"))


@pytest.fixture
def tables():
    for table in ("saturated", "unrelated"):
        node.query(f"CREATE TABLE {table} (x UInt64) ENGINE = MergeTree ORDER BY x")
    try:
        yield
    finally:
        node.query("SYSTEM FLUSH ASYNC INSERT QUEUE", timeout=30)
        for table in ("saturated", "unrelated"):
            node.query(f"DROP TABLE {table}")


@pytest.mark.parametrize("wait_for_async_insert", [0, 1])
@pytest.mark.parametrize(
    "flush_query",
    ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SYSTEM FLUSH ASYNC INSERT QUEUE unrelated"],
)
def test_saturated_pool_does_not_lock_queue_shard(
    tables, wait_for_async_insert, flush_query
):
    # One worker also means one queue shard: both tables necessarily share its mutex.
    waiter_id = f"pool_waiter_{uuid4().hex}"
    flush_id = f"explicit_flush_{uuid4().hex}"
    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            node.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")

            # Exactly two bytes reach the size threshold without the oversized-input
            # fallback. HTTP keeps parsing in the server, where the failpoint runs.
            node.http_query(
                "INSERT INTO saturated FORMAT TSV",
                data="1\n",
                params=SETTINGS,
                timeout=30,
            )
            node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=30)
            assert metric("AsynchronousInsertThreadsScheduled") == 1

            waiter = executor.submit(
                node.http_query,
                "INSERT INTO saturated FORMAT TSV",
                data="2\n",
                params={
                    **SETTINGS,
                    "wait_for_async_insert": wait_for_async_insert,
                    "query_id": waiter_id,
                },
                timeout=120,
            )
            # This is emitted with the shard lock held, just before the blocking
            # submission. Waiting for it prevents the unrelated insert racing ahead.
            node.wait_for_log_line(
                rf"\{{{waiter_id}\}}.*Scheduling async insert processing job because enough bytes accumulated",
                timeout=30,
            )

            # This insert only buffers. On the original code it times out waiting
            # for the mutex held by the producer trying to submit the second flush.
            assert (
                node.http_query(
                    "INSERT INTO unrelated FORMAT TSV",
                    data="3\n",
                    params={**SETTINGS, "async_insert_max_data_size": 1024},
                    timeout=30,
                )
                == ""
            )
            assert not waiter.done()
            assert metric("AsynchronousInsertThreadsScheduled") == 1
            assert metric("PendingAsyncInsert") == 3

            flush = executor.submit(
                node.query, flush_query, query_id=flush_id, timeout=120
            )
            node.wait_for_log_line(
                rf"\{{{flush_id}\}}.*Requested to flush asynchronous insert queue",
                timeout=30,
            )
            assert not flush.done()

            node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
            assert waiter.result(timeout=30) == ""
            assert flush.result(timeout=30) == ""
            node.query("SYSTEM FLUSH ASYNC INSERT QUEUE")

            assert node.query("SELECT x FROM saturated ORDER BY x") == "1\n2\n"
            assert node.query("SELECT x FROM unrelated") == "3\n"
            assert metric("PendingAsyncInsert") == 0
            assert metric("AsynchronousInsertThreadsScheduled") == 0
        finally:
            # Release the worker even when the regression times out, before joining
            # HTTP requests that need it to make progress.
            node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")


def test_pool_admission_parks_cpu_lease(tables):
    c_query = "SELECT sum(cityHash64(number)) FROM numbers(200000000)"
    b_id = f"pool_admission_{uuid4().hex}"
    workload_settings = "workload = 'pool_admission_w1', max_threads = 1, use_concurrency_control = 1"
    b = None
    c = None
    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            expected = node.query(c_query)
            node.query("CREATE RESOURCE pool_admission_cpu (MASTER THREAD, WORKER THREAD)")
            node.query("CREATE WORKLOAD pool_admission_w1 SETTINGS max_concurrent_threads = 1")

            node.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")
            node.http_query(
                "INSERT INTO saturated FORMAT TSV",
                data="1\n",
                params=SETTINGS,
                timeout=30,
            )
            node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=30)
            assert metric("AsynchronousInsertThreadsScheduled") == 1

            # The single-row block is 8 bytes: it is diverted to the queue and fills the batch,
            # so the query thread waits for pool admission while it holds the workload's only slot.
            b = executor.submit(
                node.query,
                f"""INSERT INTO saturated SELECT toUInt64(2) SETTINGS {workload_settings},
                async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 0,
                async_insert_max_data_size = 8, async_insert_use_adaptive_busy_timeout = 0,
                async_insert_busy_timeout_min_ms = 3600000, async_insert_busy_timeout_max_ms = 3600000""",
                query_id=b_id,
                timeout=120,
            )
            node.wait_for_log_line(
                rf"\{{{b_id}\}}.*Scheduling async insert processing job because enough bytes accumulated",
                timeout=30,
            )

            # C outlasts the first CPU quantum, which a new query gets on credit, so it needs the slot B holds.
            c = executor.submit(
                node.query, f"{c_query} SETTINGS {workload_settings}", timeout=120
            )
            assert c.result(timeout=30) == expected
            assert not b.done()

            node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
            assert b.result(timeout=30) == ""
            node.query("SYSTEM FLUSH ASYNC INSERT QUEUE")
            assert node.query("SELECT x FROM saturated ORDER BY x") == "1\n2\n"
        finally:
            node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
            for future in (b, c):
                if future is not None:
                    try:
                        future.result(timeout=60)
                    except Exception:
                        pass
            node.query("DROP WORKLOAD IF EXISTS pool_admission_w1")
            node.query("DROP RESOURCE IF EXISTS pool_admission_cpu")


@pytest.mark.parametrize("flush", ["direct", "threshold", "background"])
def test_buffer_flush_does_not_wait_for_queued_remote_insert(flush):
    # The Buffer writes to this server over 127.0.0.2 (not a local address) as a
    # user whose async inserts are queued for 10 seconds.
    receiver = f"buffer_receiver_{uuid4().hex}"
    buffer_args = {
        "direct": "1, 3600, 3600, 1, 1, 1000000000, 1000000000",
        "threshold": "1, 3600, 3600, 1, 3, 1000000000, 1000000000",
        "background": "1, 1, 3600, 0, 1000000, 0, 1000000000",
    }[flush]
    expected = {
        "direct": "[1,2]",
        "threshold": "[1,2,3,4]",
        "background": "[1,2,3]",
    }[flush]
    settings = {
        "async_insert": 1,
        "wait_for_async_insert": 1,
        "wait_for_async_insert_timeout": 5,
        "async_insert_use_adaptive_busy_timeout": 0,
        "async_insert_busy_timeout_min_ms": 50,
        "async_insert_busy_timeout_max_ms": 50,
    }
    flushes = "SELECT sum(value) FROM system.events WHERE event = 'StorageBufferFlush'"
    try:
        node.query(
            f"CREATE USER {receiver} IDENTIFIED WITH no_password SETTINGS "
            "async_insert_use_adaptive_busy_timeout = 0, "
            "async_insert_busy_timeout_min_ms = 10000, "
            "async_insert_busy_timeout_max_ms = 10000"
        )
        node.query("CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x")
        node.query(f"GRANT INSERT ON default.dst TO {receiver}")
        node.query(
            "CREATE TABLE rmt AS remote('127.0.0.2', currentDatabase(), 'dst', "
            f"'{receiver}', '')"
        )
        node.query(
            f"CREATE TABLE buf AS dst ENGINE = Buffer(currentDatabase(), rmt, {buffer_args})"
        )

        if flush == "threshold":
            # The insert below exceeds max_rows and flushes these rows first.
            node.query("INSERT INTO buf SETTINGS async_insert = 0 VALUES (3), (4)")
        elif flush == "background":
            before = int(node.query(flushes))
            node.query("INSERT INTO buf SETTINGS async_insert = 0 VALUES (3)")
            # Counted under the buffer lock, before the write to `rmt`.
            assert (
                node.query_with_retry(
                    f"SELECT ({flushes}) > {before}",
                    retry_count=300,
                    sleep_time=0.1,
                    check_callback=lambda result: result == "1\n",
                )
                == "1\n"
            )

        # The only async insert worker flushes this insert into `buf`.
        node.query("INSERT INTO buf VALUES (1), (2)", settings=settings, timeout=60)

        node.query("OPTIMIZE TABLE buf")
        assert (
            node.query("SELECT groupArray(x) FROM (SELECT x FROM dst ORDER BY x)")
            == f"{expected}\n"
        )
        node.query("SYSTEM FLUSH LOGS query_log")
        assert (
            node.query(
                "SELECT groupUniqArray(ProfileEvents['AsyncInsertQuery']) "
                f"FROM system.query_log WHERE user = '{receiver}' "
                "AND query_kind = 'Insert' AND type = 'QueryFinish'"
            )
            == "[0]\n"
        )
    finally:
        node.query("SYSTEM FLUSH ASYNC INSERT QUEUE", timeout=60)
        for table in ("buf", "rmt", "dst"):
            node.query(f"DROP TABLE IF EXISTS {table}")
        node.query(f"DROP USER IF EXISTS {receiver}")


@pytest.mark.parametrize("trigger", ["size", "deadline"])
@pytest.mark.parametrize("bad_data", [False, True])
def test_forced_flush_waits_for_batch_before_pool_admission(tables, trigger, bad_data):
    settings = {**SETTINGS, "async_insert_max_data_size": 4}
    if trigger == "deadline":
        settings["async_insert_busy_timeout_min_ms"] = 1000
        settings["async_insert_busy_timeout_max_ms"] = 1000

    flush_id = f"drain_handoff_{uuid4().hex}"
    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            node.query(f"SYSTEM ENABLE FAILPOINT {ADMISSION_FAILPOINT}")

            # The first request is acknowledged while still buffered. A subsequent
            # producer or the deadline worker removes its batch from the shard queue.
            node.http_query(
                "INSERT INTO saturated FORMAT TSV",
                data="x\n" if bad_data else "1\n",
                params=settings,
                timeout=30,
            )
            producer = None
            if trigger == "size":
                producer = executor.submit(
                    node.http_query,
                    "INSERT INTO saturated FORMAT TSV",
                    data="x\n" if bad_data else "2\n",
                    params=settings,
                    timeout=120,
                )
            node.query(f"SYSTEM WAIT FAILPOINT {ADMISSION_FAILPOINT} PAUSE", timeout=30)
            assert metric("AsynchronousInsertThreadsScheduled") == 0

            flush = executor.submit(
                node.query,
                "SYSTEM FLUSH ASYNC INSERT QUEUE",
                query_id=flush_id,
                timeout=120,
            )
            node.wait_for_log_line(
                rf"\{{{flush_id}\}}.*Will wait for finishing of 0 flushing jobs",
                timeout=30,
            )
            # An empty pool must not let the flush overlook the acknowledged row
            # in the batch paused just before admission.
            with pytest.raises(TimeoutError):
                flush.result(timeout=1)

            # Waiting for that batch must also leave the shard mutex available.
            node.http_query(
                "INSERT INTO unrelated FORMAT TSV",
                data="3\n",
                params={**SETTINGS, "async_insert_max_data_size": 1024},
                timeout=30,
            )

            node.query(f"SYSTEM DISABLE FAILPOINT {ADMISSION_FAILPOINT}")
            if producer is not None:
                assert producer.result(timeout=30) == ""
            assert flush.result(timeout=30) == ""
            expected = "" if bad_data else "1\n2\n" if trigger == "size" else "1\n"
            assert node.query("SELECT x FROM saturated ORDER BY x") == expected
            node.query("SYSTEM FLUSH ASYNC INSERT QUEUE")
            assert node.query("SELECT x FROM unrelated") == "3\n"
            assert metric("PendingAsyncInsert") == 0
        finally:
            node.query(f"SYSTEM DISABLE FAILPOINT {ADMISSION_FAILPOINT}")


@pytest.mark.parametrize("flush_on_shutdown", [False, True])
def test_shutdown_handles_batch_before_pool_admission(flush_on_shutdown):
    shutdown_node = node if flush_on_shutdown else node_no_flush
    introspection = Client(shutdown_node.ip_address, 9010, command=cluster.client_bin_path)
    table = f"shutdown_pending_{uuid4().hex}"
    shutdown_node.query(f"CREATE TABLE {table} (x UInt64) ENGINE = MergeTree ORDER BY x")

    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            stop = None
            try:
                shutdown_node.query(f"SYSTEM ENABLE FAILPOINT {ADMISSION_FAILPOINT}")
                # A deadline-triggered batch contains an acknowledged insert and has no
                # producer connection left for server shutdown to wait on.
                assert (
                    shutdown_node.http_query(
                        f"INSERT INTO {table} FORMAT TSV",
                        data="1\n",
                        params={
                            **SETTINGS,
                            "async_insert_max_data_size": 1024,
                            "async_insert_busy_timeout_min_ms": 1000,
                            "async_insert_busy_timeout_max_ms": 1000,
                        },
                        timeout=30,
                    )
                    == ""
                )
                shutdown_node.query(f"SYSTEM WAIT FAILPOINT {ADMISSION_FAILPOINT} PAUSE", timeout=30)
                assert shutdown_node.query("SELECT value FROM system.metrics WHERE metric = 'AsynchronousInsertThreadsScheduled'") == "0\n"

                stop = executor.submit(shutdown_node.stop_clickhouse, stop_wait_sec=60, kill=False)
                shutdown_node.wait_for_log_line("Shutting down the asynchronous insertion queue", timeout=30)
                assert not stop.done()
                # Normal listeners have closed. The introspection listener remains
                # available until after the async queue and database catalog shut down.
                introspection.query(f"SYSTEM DISABLE FAILPOINT {ADMISSION_FAILPOINT}", timeout=30)
                stop.result(timeout=90)
                assert shutdown_node.contains_in_log("Asynchronous insertion queue finished", from_host=True)
                assert shutdown_node.contains_in_log("Background threads finished", from_host=True)
            finally:
                if stop is None:
                    shutdown_node.query(f"SYSTEM DISABLE FAILPOINT {ADMISSION_FAILPOINT}")
                elif not stop.done():
                    introspection.query(f"SYSTEM DISABLE FAILPOINT {ADMISSION_FAILPOINT}", timeout=30)
                    stop.result(timeout=90)
                if stop is not None:
                    shutdown_node.start_clickhouse()

        expected = "1\n" if flush_on_shutdown else "0\n"
        assert shutdown_node.query(f"SELECT count() FROM {table}") == expected
    finally:
        shutdown_node.query(f"DROP TABLE {table}")


def test_failed_schedule_finishes_batch_and_keeps_deadline_worker(tables):
    # Only the deadline worker flushes: the size threshold is never reached.
    settings = {
        **SETTINGS,
        "wait_for_async_insert": 1,
        "wait_for_async_insert_timeout": 10,
        "async_insert_max_data_size": 1024,
        "async_insert_busy_timeout_min_ms": 500,
        "async_insert_busy_timeout_max_ms": 500,
    }
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {SCHEDULE_FAILPOINT}")
        # The worker takes the batch out of the queue and fails to schedule it.
        error = node.http_query_and_get_error(
            "INSERT INTO saturated FORMAT TSV", data="1\n", params=settings, timeout=60
        )
        assert "MEMORY_LIMIT_EXCEEDED" in error, error

        # The same worker still flushes the next batch of its shard by the deadline.
        assert (
            node.http_query(
                "INSERT INTO saturated FORMAT TSV",
                data="2\n",
                params=settings,
                timeout=60,
            )
            == ""
        )
        assert node.query("SELECT x FROM saturated") == "2\n"
        assert metric("PendingAsyncInsert") == 0
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {SCHEDULE_FAILPOINT}")


def forwarded_inserts_async_insert_query(log_comment):
    node.query("SYSTEM FLUSH LOGS query_log")
    return node.query(
        "SELECT ProfileEvents['AsyncInsertQuery'] FROM system.query_log "
        f"WHERE log_comment = '{log_comment}' AND is_initial_query = 0 "
        "AND query_kind = 'Insert' AND type = 'QueryFinish'"
    )


def drop_loopback_tables():
    node.query("SYSTEM FLUSH ASYNC INSERT QUEUE", timeout=30)
    for table in ("mv", "rmt", "src", "dist", "dst"):
        node.query(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("target", ["distributed", "remote_function", "local_shard"])
def test_flush_does_not_wait_for_queued_remote_insert(target):
    log_comment = f"sync_send_{uuid4().hex}"
    settings = {**DEADLOCK_SETTINGS, "log_comment": log_comment}
    node.query("CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x")
    try:
        if target == "distributed":
            node.query(
                "CREATE TABLE dist AS dst "
                "ENGINE = Distributed(self_via_loopback, currentDatabase(), dst)"
            )
            settings["distributed_foreground_insert"] = 1
            insert = "INSERT INTO dist VALUES (1)"
        else:
            node.query("CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x")
            node.query(
                "CREATE TABLE rmt (x UInt64) "
                "AS remote('127.0.0.2', currentDatabase(), 'dst')"
            )
            node.query("CREATE MATERIALIZED VIEW mv TO rmt AS SELECT x FROM src")
            if target == "local_shard":
                # Only remote shards go to the background queue. The flush writes this
                # local shard inline, including the view's synchronous send back to us.
                node.query(
                    "CREATE TABLE dist AS src "
                    "ENGINE = Distributed(local_shard, currentDatabase(), src)"
                )
                settings["distributed_foreground_insert"] = 0
                insert = "INSERT INTO dist VALUES (1)"
            else:
                insert = "INSERT INTO src VALUES (1)"

        # The flush holds the only worker while it sends the rows to this server
        # and waits for them, so a queued forwarded insert is never flushed.
        node.query(insert, settings=settings, timeout=60)
        assert node.query("SELECT x FROM dst") == "1\n"
        assert forwarded_inserts_async_insert_query(log_comment) == "0\n"
    finally:
        drop_loopback_tables()


def test_background_send_from_flush_still_uses_remote_async_insert():
    log_comment = f"background_send_{uuid4().hex}"
    settings = {
        **DEADLOCK_SETTINGS,
        "distributed_foreground_insert": 0,
        "log_comment": log_comment,
    }
    node.query("CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x")
    try:
        node.query(
            "CREATE TABLE dist AS dst "
            "ENGINE = Distributed(self_via_loopback, currentDatabase(), dst)"
        )
        node.query("INSERT INTO dist VALUES (1)", settings=settings, timeout=60)
        node.query("SYSTEM FLUSH DISTRIBUTED dist", timeout=60)
        assert node.query("SELECT x FROM dst") == "1\n"
        # The flush does not wait for a background send, so the receiving server
        # still decides, and its default queues the insert.
        assert forwarded_inserts_async_insert_query(log_comment) == "1\n"
    finally:
        drop_loopback_tables()
