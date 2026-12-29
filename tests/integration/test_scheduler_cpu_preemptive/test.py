# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

import threading
import time

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    stay_alive=True,
    main_configs=[
        # Sorts before the 99-custom_config.xml of with_custom_config, so that file overrides it.
        "configs/00_cpu_slot_preemption.xml",
    ],
    with_zookeeper=True,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(scope="function", autouse=True)
def clear_workloads_and_resources():
    node.query(
        """
        drop workload if exists production2;
        drop workload if exists development2;
        drop workload if exists staging;
        drop workload if exists production;
        drop workload if exists development;
        drop workload if exists admin;
        drop workload if exists victim;
        drop workload if exists competitor;
        drop workload if exists all;
        drop resource if exists cpu;
    """
    )
    yield


@pytest.fixture(scope="function")
def with_custom_config(request):
    for name, server_settings in request.param.items():
        node = cluster.instances[name]
        xml = "".join(f"<{k}>{v}</{k}>" for k, v in server_settings.items())
        node.exec_in_container(
            [
                "bash",
                "-c",
                f"echo '<clickhouse>{xml}</clickhouse>' > /etc/clickhouse-server/config.d/99-custom_config.xml",
            ]
        )
        node.query("system reload config")
        for setting, value in server_settings.items():
            assert node.query(f"select value from system.server_settings where name = '{setting}'") == f"{value}\n", setting
    yield
    for name, server_settings in request.param.items():
        node = cluster.instances[name]
        node.exec_in_container(
            [
                "bash",
                "-c",
                "rm -f /etc/clickhouse-server/config.d/99-custom_config.xml",
            ]
        )
        node.query("system reload config")


def assert_profile_event(node, query_id, profile_event, check):
    assert check(
        int(
            node.query(
                f"select ProfileEvents['{profile_event}'] from system.query_log where current_database = currentDatabase() and query_id = '{query_id}' and type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
            )
        )
    )


def test_create_workload():
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=100;
        create workload admin in all settings priority=0;
        create workload production in all settings priority=1, weight=9;
        create workload development in all settings priority=1, weight=1, max_cpus=2;
    """
    )

    def do_checks():
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/admin/%' and type='request_queue'"
            )
            == "1\n"
        )
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/admin' and type='workload' and priority=0"
            )
            == "1\n"
        )
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/production/%' and type='request_queue'"
            )
            == "1\n"
        )
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/production' and type='workload' and weight=9"
            )
            == "1\n"
        )
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/development/%' and type='request_queue'"
            )
            == "1\n"
        )
        assert (
            node.query(
                "select count() from system.scheduler where path ilike '%/all/%' and type='inflight_limit' and resource='cpu' and max_requests=100"
            )
            == "1\n"
        )

    do_checks()
    node.restart_clickhouse()  # Check that workloads persist
    do_checks()


@pytest.mark.parametrize(
    "with_custom_config",
    [
        pytest.param(
            {'node': {"cpu_slot_preemption_timeout_ms": "60000"}},
            id="cpu-slot-preemption-timeout-60s",
        )
    ],
    indirect=True,
)
def test_independent_pools(with_custom_config):
    if (
        node.is_built_with_address_sanitizer()
        or node.is_built_with_thread_sanitizer()
        or node.is_built_with_memory_sanitizer()
        or node.is_built_with_llvm_coverage()
    ):
        pytest.skip("doesn't fit in timeouts due to heavy workload")

    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all;
        create workload production in all settings max_concurrent_threads=15;
        create workload development in all settings max_concurrent_threads=10;
        create workload admin in all settings max_concurrent_threads=5;
    """
    )

    def query_thread(workload):
        node.query(
            f"select count(*) from numbers_mt(10000000000) settings workload='{workload}', max_threads=100",
            query_id=f"test_{workload}",
        )

    threads = [
        threading.Thread(target=query_thread, args=('production',)),
        threading.Thread(target=query_thread, args=('development',)),
        threading.Thread(target=query_thread, args=('admin',)),
    ]

    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    def assert_query(node, query_id, slots):
        node.query("SYSTEM FLUSH LOGS")
        # Note that we cannot guarantee that all slots that should be (a) granted, (b) acquired and (c) passed to a thread, will actually undergo even the first stage before query finishes
        # So any attempt to make a stricter checks here lead to flakiness due to described race condition. Workaround would require failpoint.
        # We assume threads will never be preempted and downscaled and upscaled again, so we can check ConcurrencyControlSlotsAcquired against limit
        assert_profile_event(
            node,
            query_id,
            "ConcurrencyControlSlotsAcquired",
            lambda x: x <= slots,
        )
        # Short preemptions may happen due to lags in the scheduler thread, but dowscales should not. To enforce that we set high preemption timeout.
        assert_profile_event(
            node,
            query_id,
            "ConcurrencyControlDownscales",
            lambda x: x == 0,
        )
        # Verify ConcurrencyControlWaitMicroseconds is populated at query level.
        # With independent pools all running concurrently, each query will experience
        # scheduler wait time > 0. This serves as a smoke test for the wait timer fix
        # (the metric is tracked at ThreadGroup level, not per-thread).
        assert_profile_event(
            node,
            query_id,
            "ConcurrencyControlWaitMicroseconds",
            lambda x: x > 0,
        )
        # NOTE: checking thread_ids length is pointless, because query could downscale and then upscale again, gaining more threads than slots

    assert_query(node, 'test_production', 15)
    assert_query(node, 'test_development', 10)
    assert_query(node, 'test_admin', 5)


# For debugging purposes
LOG = []
LOG_LOCK = threading.Lock()
def mylog(message: str, *args) -> None:
    # Format a human-readable timestamp and append a tuple to LOG
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
    with LOG_LOCK:
        LOG.append((timestamp, message, args))


class QueryPool:
    def __init__(self, num_queries: int, workload: str) -> None:
        self.num_queries: int = num_queries
        self.workload: str = workload
        self.stop_event: threading.Event = threading.Event()
        self.threads: list[threading.Thread] = []
        self.stopped: bool = True
        self.errors: int = 0
        self._errors_lock: threading.Lock = threading.Lock()

    def start_random(self, max_billions: int, max_threads: int) -> None:
        assert self.stopped, "Pool is already running"
        self.stopped = False

        def query_thread() -> None:
            while not self.stop_event.is_set():
                mylog(f"Running query in workload {self.workload}")
                node.query(
                    f"WITH {max_billions * 1000000000} AS T, (SELECT (T / 2) + (rand64() % T) / 2)::UInt64 AS N SELECT count(*) FROM numbers_mt(N) SETTINGS "
                    f"workload='{self.workload}', max_threads={max_threads}"
                )

        for _ in range(self.num_queries):
            self.threads.append(threading.Thread(target=query_thread, args=()))
        for thread in self.threads:
            thread.start()

    def start_fixed(self, billions: int, max_threads: int) -> None:
        assert self.stopped, "Pool is already running"
        self.stopped = False

        def query_thread() -> None:
            while not self.stop_event.is_set():
                mylog(f"Running query in workload {self.workload}")
                node.query(
                    f"with (select {billions * 1000000000})::UInt64 as n select count(*) from numbers_mt(n) settings "
                    f"workload='{self.workload}', max_threads={max_threads}"
                )

        for _ in range(self.num_queries):
            self.threads.append(threading.Thread(target=query_thread, args=()))
        for thread in self.threads:
            thread.start()

    def start_fixed_stop_on_error(self, billions: int, max_threads: int) -> None:
        assert self.stopped, "Pool is already running"
        self.stopped = False

        def query_thread() -> None:
            while not self.stop_event.is_set():
                mylog(f"Running query in workload {self.workload}")
                try:
                    node.query(
                        f"with (select {billions * 1000000000})::UInt64 as n select count(*) from numbers_mt(n) settings "
                        f"workload='{self.workload}', max_threads={max_threads}"
                    )
                except QueryRuntimeException as e:
                    mylog(f"Query in workload {self.workload} failed with exception: {e}")
                    with self._errors_lock:
                        self.errors += 1

        for _ in range(self.num_queries):
            self.threads.append(threading.Thread(target=query_thread, args=()))
        for thread in self.threads:
            thread.start()

    def start_short_ignore_expected(self, count: int, max_threads: int, expected_errors: list[str]) -> None:
        """Start running short queries, ignoring specified expected errors."""
        assert self.stopped, "Pool is already running"
        self.stopped = False

        def query_thread() -> None:
            while not self.stop_event.is_set():
                mylog(f"Running query in workload {self.workload}")
                try:
                    node.query(
                        f"SELECT sum(number) FROM numbers({count}) SETTINGS "
                        f"workload='{self.workload}', max_threads={max_threads}"
                    )
                except QueryRuntimeException as e:
                    error_str = str(e)
                    if not any(expected in error_str for expected in expected_errors):
                        mylog(f"Query in workload {self.workload} failed with unexpected exception: {e}")
                        with self._errors_lock:
                            self.errors += 1

        for _ in range(self.num_queries):
            self.threads.append(threading.Thread(target=query_thread, args=()))
        for thread in self.threads:
            thread.start()

    def get_errors(self) -> int:
        with self._errors_lock:
            return self.errors

    def wait_for_all_errors(self) -> None:
        """Wait until all threads have failed with errors, then stop the pool."""
        while True:
            with self._errors_lock:
                if self.errors >= self.num_queries:
                    break
            time.sleep(0.01)
        self.stop()

    def stop(self) -> None:
        mylog(f"Stopping workload {self.workload}")
        self.stop_event.set()
        for thread in self.threads:
            thread.join()
        self.threads.clear()
        self.stop_event = threading.Event()
        self.stopped = True
        mylog(f"Workload {self.workload} stopped")


def get_all_dequeued_costs() -> dict[str, float]:
    rows = node.query(
        "select path, dequeued_cost from system.scheduler where resource='cpu' and type='workload'"
    ).strip().split('\n')
    return {line.split()[0].split('/')[-1]: float(line.split()[1]) for line in rows if line}


# Checks that each workload receives specified share of CPU nanoseconds (dequeued_cost)
def ensure_shares(minimum_runtime: float, assertions: list[tuple[str, float]]) -> None:
    mylog("Starting ensure_shares")
    time.sleep(0.2) # Give opportunity to all workloads to start participation
    initial_costs = get_all_dequeued_costs()
    mylog(f"Initial costs: {initial_costs}")
    time.sleep(minimum_runtime)
    while True:
        time.sleep(0.1)
        current_costs = get_all_dequeued_costs()
        deltas = {workload: current_costs[workload] - initial_costs[workload] for workload, _ in assertions}
        total_delta = sum(deltas.values())
        mylog(f"Current deltas: {deltas}, total delta: {total_delta}")
        if total_delta > 0 and all(
            abs(deltas[workload] / total_delta - share) / share < 0.1
            for workload, share in assertions
        ):
            break
    mylog("Finished ensure_shares")


def test_threads_oversubscription():
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=1;
        create workload production in all;
    """
    )

    production = QueryPool(10, "production")
    production.start_fixed(1, 2)
    time.sleep(2)
    production.stop()


@pytest.mark.parametrize(
    "queries,threads,production_length,development_length,randomize",
    [
        pytest.param(10, 2, 1, 1, False, id="fixed_equal"),
        pytest.param(10, 2, 4, 0.5, False, id="fixed_longer_prd"),
        pytest.param(10, 2, 0.5, 4, False, id="fixed_longer_dev"),
        pytest.param(10, 2, 1, 1, True, id="random_equal"),
        pytest.param(10, 2, 4, 0.5, True, id="random_longer_prd"),
        pytest.param(10, 2, 0.5, 4, True, id="random_longer_dev"),
    ]
)
def test_cpu_time_fairness(queries, threads, production_length, development_length, randomize):
    if (
        node.is_built_with_address_sanitizer()
        or node.is_built_with_thread_sanitizer()
        or node.is_built_with_memory_sanitizer()
        or node.is_built_with_llvm_coverage()
    ):
        pytest.skip("doesn't fit in timeouts due to heavy workload")

    # We use max_cpus=1 to make sure that we have voilated constraint.
    # In CI we should have at least one CPU core, so we never hit CPU bottleneck w/o hitting scheduler limit.
    # This turns ON fair scheduling and we test should not be flaky.
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=8, max_cpus=1;
        create workload production in all settings weight=3;
        create workload development in all;
    """
    )

    production = QueryPool(queries, "production")
    development = QueryPool(queries, "development")

    if randomize:
        production.start_random(production_length, threads)
        development.start_random(development_length, threads)
    else:
        production.start_fixed(production_length, threads)
        development.start_fixed(development_length, threads)

    ensure_shares(
        0.4,
        [
            ("production", 0.75),
            ("development", 0.25),
        ],
    )
    production.stop()
    development.stop()


class DynamicQueryPool:
    def __init__(self, workload: str) -> None:
        self.workload: str = workload
        self._lock = threading.Lock()
        self._next_id: int = 1
        self._threads: dict[int, tuple[threading.Thread, threading.Event]] = {}

    def start(self, billions: int, max_threads: int) -> int:
        with self._lock:
            thread_id = self._next_id
            self._next_id += 1

        stop_event = threading.Event()

        def query_thread(local_stop_event: threading.Event, tid: int) -> None:
            while not local_stop_event.is_set():
                mylog(f"Running query in workload {self.workload}, thread_id={tid}")
                node.query(
                    f"with (select {billions * 1000000000})::UInt64 as n select count(*) from numbers_mt(n) settings "
                    f"workload='{self.workload}', max_threads={max_threads}"
                )

        thread = threading.Thread(target=query_thread, args=(stop_event, thread_id))
        with self._lock:
            self._threads[thread_id] = (thread, stop_event)
        thread.start()
        return thread_id

    def stop(self, thread_id: int) -> None:
        with self._lock:
            pair = self._threads.get(thread_id)
        if not pair:
            return
        thread, stop_event = pair
        mylog(f"Stopping workload {self.workload}, thread_id={thread_id}")
        stop_event.set()
        thread.join()
        with self._lock:
            self._threads.pop(thread_id, None)
        mylog(f"Workload {self.workload} thread_id={thread_id} stopped")


@pytest.mark.parametrize(
    "with_custom_config",
    [
        pytest.param(
            {'node': {"cpu_slot_preemption_timeout_ms": "1"}},
            id="cpu-slot-preemption-timeout-1ms",
        )
    ],
    indirect=True,
)
def test_downscaling(with_custom_config):
    if node.is_built_with_address_sanitizer() or node.is_built_with_thread_sanitizer() or node.is_built_with_llvm_coverage():
        pytest.skip("doesn't fit in timeouts due to heavy workload")

    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=2;
        create workload development in all;
    """
    )

    development = DynamicQueryPool("development")

    active_ids: list[int] = []
    try:
        for _ in range(2):
            # Gradually increase concurrency to 4
            for _ in range(4):
                tid = development.start(billions=1, max_threads=2)
                active_ids.append(tid)
                time.sleep(0.05)
            # Gradually decrease back to 0
            for tid in reversed(active_ids):
                development.stop(tid)
                time.sleep(0.05)
            active_ids.clear()
    finally:
        for tid in active_ids:
            development.stop(tid)


def test_drop_workload_during_query():
    """Test for race condition when a workload is dropped while queries are still running.
    Uses short queries to maximize the chance of hitting the race condition with query finish.
    """
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all;
        create workload production in all;
    """
    )

    # Start query pool with short queries, ignoring expected errors when workload is dropped
    production = QueryPool(4, "production")
    production.start_short_ignore_expected(
        100000,
        1,
        ["RESOURCE_ACCESS_DENIED", "INVALID_SCHEDULER_NODE"]
    )

    stop_event = threading.Event()

    def drop_create_thread():
        while not stop_event.is_set():
            try:
                node.query("DROP WORKLOAD IF EXISTS production")
                node.query("CREATE WORKLOAD IF NOT EXISTS production IN all")
            except QueryRuntimeException:
                pass  # Ignore errors during drop/create

    # Start drop/create thread
    drop_create_t = threading.Thread(target=drop_create_thread)
    drop_create_t.start()

    # Run for 5 seconds
    time.sleep(5)

    # Stop all threads
    stop_event.set()
    drop_create_t.join()
    production.stop()

    # Check for unexpected errors
    assert production.get_errors() == 0, "Unexpected errors occurred"


def test_create_workload_under_load():
    """Test that creating a WORKLOAD while queries are running does not cause crashes or deadlocks."""
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=3;
        create workload production in all settings weight=1;
        create workload development in all settings weight=1, max_cpus=1;
    """
    )

    production = QueryPool(2, "production")
    production.start_fixed_stop_on_error(1, 2)
    development = QueryPool(2, "development")
    development.start_fixed_stop_on_error(1, 2)
    time.sleep(1)

    assert production.get_errors() == 0, "Errors occurred in production workload"
    assert development.get_errors() == 0, "Errors occurred in development workload"

    # Try to create a new workload while the queries are running
    # This is sibling workload, so it should not affect existing queries
    node.query(
        "create workload staging in all settings weight=2, max_cpus=1;"
    )
    time.sleep(1)
    assert production.get_errors() == 0, "Errors occurred in production workload"
    assert development.get_errors() == 0, "Errors occurred in development workload"

    # This make production non-usable, as it will be not a leaf workload anymore
    node.query(
        "create workload production2 in production;"
    )
    time.sleep(1)
    production.wait_for_all_errors()
    assert development.get_errors() == 0, "Errors occurred in development workload"

    # Restart load inside new workload
    production2 = QueryPool(2, "production2")
    production2.start_fixed_stop_on_error(1, 2)

    # This make development non-usable, as it will be not a leaf workload anymore
    node.query(
        "create workload development2 in development;"
    )
    time.sleep(1)
    development.wait_for_all_errors()
    assert production2.get_errors() == 0, "Errors occurred in production2 workload"

    # Restart load inside new workload
    development2 = QueryPool(2, "development2")
    development2.start_fixed_stop_on_error(1, 2)

    # Cleanup
    production2.stop()
    development2.stop()
    assert development2.get_errors() == 0, "Errors occurred in development2 workload"
    assert production2.get_errors() == 0, "Errors occurred in production2 workload"


# A worker whose preempted CPU lease is not granted back in time is downscaled. When the competing query
# finishes and the capacity is back, the same query starts a thread for it again, without waiting for its
# threads to push to the executor's global queue (each step here takes ~1 s of CPU, and a thread that runs
# only local tasks pushes after 128 of them).
@pytest.mark.parametrize(
    "with_custom_config",
    [{"node": {"cpu_slot_preemption_timeout_ms": 100}}],
    indirect=True,
)
def test_worker_replaced_after_downscale(with_custom_config):
    if node.is_built_with_address_sanitizer() or node.is_built_with_thread_sanitizer() or node.is_built_with_llvm_coverage():
        pytest.skip("doesn't fit in timeouts due to heavy workload")

    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=4;
        create workload victim in all;
        create workload competitor in all;
    """
    )

    victim_id = "test_worker_replaced_after_downscale_victim"
    competitor_id = "test_worker_replaced_after_downscale_competitor"
    # CPU-bound steps of ~1 s each with little memory; the query runs until it is killed.
    hashes = "number"
    for _ in range(150):
        hashes = f"cityHash64({hashes})"
    heavy = f"select count() from numbers_mt(1000000000000) where not ignore({hashes}) settings max_block_size=5000000, max_threads=4"
    errors = {}

    def run(name, query_id, workload):
        try:
            node.query(f"{heavy}, workload='{workload}'", query_id=query_id)
        except QueryRuntimeException as e:
            errors[name] = e

    def wait_for(condition, what, timeout=60):
        deadline = time.monotonic() + timeout
        while not condition():
            assert time.monotonic() < deadline, f"Timed out waiting for {what}, errors: {errors}"
            time.sleep(0.1)

    def victim_event(profile_event):
        value = node.query(
            f"select ProfileEvents['{profile_event}'] from system.processes where query_id = '{victim_id}'"
        ).strip()
        return int(value) if value else 0

    victim = threading.Thread(target=run, args=("victim", victim_id, "victim"))
    competitor = threading.Thread(target=run, args=("competitor", competitor_id, "competitor"))
    try:
        victim.start()
        wait_for(lambda: victim_event("ConcurrencyControlUpscales") >= 4, "the victim to take all slots")
        # The victim holds all slots, so any later upscale replaces a downscaled worker, even one replaced before the kill.
        upscales = victim_event("ConcurrencyControlUpscales")

        # The competitor takes its share, so the victim's workers are preempted and downscaled after the timeout.
        competitor.start()
        wait_for(lambda: victim_event("ConcurrencyControlDownscales") >= 1, "the victim to be downscaled")

        node.query(f"kill query where query_id = '{competitor_id}' sync")
        wait_for(
            lambda: victim_event("ConcurrencyControlUpscales") > upscales,
            "the victim to start a thread for the released capacity",
            timeout=15,
        )
    finally:
        try:
            node.query(f"kill query where query_id in ('{victim_id}', '{competitor_id}') sync")
        finally:
            for thread in (victim, competitor):
                if thread.ident is not None:
                    thread.join()


# A CPU slot granted while the only running thread of a query is inside a task gets its thread at once, not when
# that task ends. The single task here sleeps, so only the grant can start the second thread.
@pytest.mark.parametrize(
    "query, ready_rows",
    [
        # The second thread is requested at the start of the query: two sources are ready.
        pytest.param(
            "select sleep(300) from numbers(1) union all select sleep(300) from numbers(1)",
            1,
            id="requested_at_start",
        ),
        # The second thread is requested later: the query starts with one task, which fills the set.
        pytest.param(
            "select sleep(300) from numbers_mt(2) where toString(number) not in (select 'x')",
            2,
            id="requested_later",
        ),
    ],
)
def test_thread_starts_on_grant(query, ready_rows):
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=2;
        create workload victim in all;
        create workload competitor in all;
    """
    )

    victim_id = "test_thread_starts_on_grant_victim"
    competitor_id = "test_thread_starts_on_grant_competitor"
    settings = "function_sleep_max_microseconds_per_block=300000000, max_block_size=1"
    errors = {}

    def run(name, query_id, text):
        try:
            node.query(text, query_id=query_id)
        except QueryRuntimeException as e:
            errors[name] = e

    def wait_for(condition, what, timeout=60):
        deadline = time.monotonic() + timeout
        while not condition():
            assert time.monotonic() < deadline, f"Timed out waiting for {what}, errors: {errors}"
            time.sleep(0.1)

    def victim_value(expression):
        value = node.query(f"select {expression} from system.processes where query_id = '{victim_id}'").strip()
        return int(value) if value else 0

    def scheduler_value(column, node_type, path):
        return int(
            node.query(
                f"select sum({column}) from system.scheduler where resource = 'cpu' and type = '{node_type}' and path like '{path}'"
            )
        )

    # It sleeps because a query that uses CPU gives its slot back after every quantum.
    competitor = threading.Thread(
        target=run,
        args=(
            "competitor",
            competitor_id,
            f"select sleep(300) settings {settings}, max_threads=1, workload='competitor'",
        ),
    )
    victim = threading.Thread(
        target=run,
        args=("victim", victim_id, f"{query} settings {settings}, max_threads=2, workload='victim'"),
    )
    try:
        competitor.start()
        wait_for(
            lambda: scheduler_value("inflight_requests", "inflight_limit", "/all/%") == 1,
            "the competitor to take a slot",
        )

        victim.start()
        wait_for(lambda: victim_value("read_rows") >= ready_rows, "the victim to sleep")
        wait_for(
            lambda: scheduler_value("queue_length", "request_queue", "%/victim/%") == 1,
            "the victim to request the second slot",
        )
        upscales = victim_value("ProfileEvents['ConcurrencyControlUpscales']")

        node.query(f"kill query where query_id = '{competitor_id}' sync")
        wait_for(
            lambda: victim_value("ProfileEvents['ConcurrencyControlUpscales']") > upscales,
            "the victim to start a thread on the granted slot",
            timeout=30,
        )
    finally:
        try:
            node.query(f"kill query where query_id in ('{victim_id}', '{competitor_id}') sync")
        finally:
            for thread in (victim, competitor):
                if thread.ident is not None:
                    thread.join()
