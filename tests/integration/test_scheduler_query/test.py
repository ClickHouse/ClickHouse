# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

import threading
import time

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster, ClickHouseInstance

cluster = ClickHouseCluster(__file__)

node: ClickHouseInstance = cluster.add_instance(
    "node",
    stay_alive=True,
    main_configs=[],
    with_zookeeper=True,
    cpu_limit=15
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
        drop workload if exists production;
        drop workload if exists development;
        drop workload if exists main;
        drop workload if exists admin;
        drop workload if exists all;
        drop resource if exists query;
    """
    )
    yield


def assert_profile_event(node, query_id, profile_event, check) -> None:
    assert check(
        int(
            node.query(
                f"select ProfileEvents['{profile_event}'] from system.query_log where "
                "current_database = currentDatabase() and query_id = '{query_id}' and "
                "type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
            )
        )
    )


def test_create() -> None:
    node.query(
        """
        create resource query (query);
        create workload all settings max_concurrent_queries=20;
        create workload admin in all settings priority=0;
        create workload main in all settings priority=1, max_concurrent_queries=10;
        create workload production in main settings weight=9;
        create workload development in main settings weight=1, max_concurrent_queries=5;
    """
    )

    def do_checks() -> None:
        common_select_part = "select count() from system.scheduler where resource='query' and path ilike"

        assert node.query(f"{common_select_part} '%/admin/%' and type='allocation_queue'") == "1\n"

        assert (
            node.query(f"{common_select_part} '%/admin' and type='workload' and priority=0") == "1\n"
        )

        assert node.query(f"{common_select_part} '%/production/%' and type='allocation_queue'") == "1\n"

        assert (
            node.query(f"{common_select_part} '%/production' and type='workload' and weight=9")
            == "1\n"
        )

        assert node.query(f"{common_select_part} '%/development/%' and type='allocation_queue'") == "1\n"

        assert (
            node.query(
                f"{common_select_part} '%/all/%' and type='allocation_limit' and "
                "resource='query' and max_cost=20"
            )
            == "1\n"
        )

    do_checks()
    node.restart_clickhouse()  # Check that workloads persist
    do_checks()


class QueryPool:
    def __init__(self, num_queries: int, workload: str) -> None:
        self.num_queries: int = num_queries
        self.workload: str = workload
        self.stop_event: threading.Event = threading.Event()
        self.threads: list[threading.Thread] = []
        self.stopped: bool = True
        self.last_error: str = None

    def start(self) -> None:
        assert self.stopped, "Pool is already running"

        def query_thread() -> None:
            while not self.stop_event.is_set():
                try:
                    node.query(
                        f"select count(*) from numbers_mt(100000000) settings "
                        f"workload='{self.workload}', max_threads=2"
                    )
                except Exception as ex:
                    self.last_error = str(ex)

        for _ in range(self.num_queries):
            self.threads.append(threading.Thread(target=query_thread, args=()))
        for thread in self.threads:
            thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        for thread in self.threads:
            thread.join()
        self.threads.clear()
        self.stop_event = threading.Event()
        self.stopped = True


def concurrent_queries() -> int:
    # This query has a slot too, in the implicit workload `default`
    return int(
        node.query(
            "select value - 1 from system.metrics where name='ConcurrentQueryAcquired'"
        ).strip()
    )


def ensure_total_concurrency(limit: int) -> None:
    for _ in range(10):
        assert concurrent_queries() <= limit
        time.sleep(0.1)
    while concurrent_queries() < limit:
        time.sleep(0.1)


def inflight_queries(workload) -> int:
    return int(
        node.query(
            f"select allocations from system.scheduler where "
            f"path like '%/{workload}/limit' and resource='query'"
        ).strip()
    )


def ensure_workload_concurrency(workload, limit: int) -> None:
    for _ in range(10):
        assert inflight_queries(workload) <= limit
        time.sleep(0.1)
    while inflight_queries(workload) < limit:
        time.sleep(0.1)


def queued_queries(workload) -> int:
    return int(
        node.query(
            f"select queue_length from system.scheduler where "
            f"path like '%/{workload}/%' and type='allocation_queue' and resource='query'"
        ).strip()
    )


def test_max_concurrent_queries() -> None:
    node.query(
        """
        create resource query (query);
        create workload all settings max_concurrent_queries=6;
        create workload admin in all settings priority=0;
        create workload main in all settings priority=1, max_concurrent_queries=4;
        create workload production in main settings weight=9;
        create workload development in main settings weight=1, max_concurrent_queries=2;
    """
    )

    admin = QueryPool(6, "admin")
    production = QueryPool(6, "production")
    development = QueryPool(6, "development")

    production.start()
    ensure_total_concurrency(4)
    ensure_workload_concurrency("main", 4)
    production.stop()

    development.start()
    ensure_total_concurrency(2)
    ensure_workload_concurrency("development", 2)
    development.stop()

    production.start()
    development.start()
    ensure_total_concurrency(4)
    admin.start()
    ensure_total_concurrency(6)
    ensure_workload_concurrency("all", 6)
    production.stop()
    development.stop()
    admin.stop()


def test_max_waiting_queries_reached() -> None:
    node.query(
        """
        create resource query (query);
        create workload all settings max_concurrent_queries=1, max_waiting_queries=1;
        """
    )

    pool_all = QueryPool(6, "all")

    pool_all.start()
    ensure_total_concurrency(1)
    ensure_workload_concurrency("all", 1)
    pool_all.stop()
    assert "Workload 'all' limit `max_waiting_queries` has been reached: 1 of 1" in pool_all.last_error


def test_max_waiting_queries_updated() -> None:
    # Regression for #101901: CREATE OR REPLACE WORKLOAD must propagate a max_waiting_queries change
    # to the queue's limit. Before query-aware scheduling the queue kept its initial limit, so a
    # raised limit was silently ignored and queries were still rejected against the old value.
    node.query(
        """
        create resource query (query);
        create workload all settings max_concurrent_queries=1, max_waiting_queries=1;
        create or replace workload all settings max_concurrent_queries=1, max_waiting_queries=3;
        """
    )

    holder_error: list[str] = []
    waiter_errors: list[str] = []

    def hold_the_slot() -> None:
        try:
            node.query(
                "select sleepEachRow(1) from numbers(300) "
                "settings max_block_size=1, workload='all'",
                query_id="max_waiting_updated_holder",
            )
        except QueryRuntimeException as e:
            holder_error.append(str(e))  # expected: killed at teardown

    def wait_for_the_slot() -> None:
        try:
            node.query("select 1 settings workload='all'")
        except Exception as e:
            waiter_errors.append(str(e))

    holder = threading.Thread(target=hold_the_slot)
    holder.start()
    waiters: list[threading.Thread] = []
    try:
        while (
            node.query(
                "select count() from system.processes where query_id = 'max_waiting_updated_holder'"
            ).strip()
            == "0"
        ):
            assert not holder_error, holder_error
            time.sleep(0.1)

        # The holder keeps the only slot, so these queries wait in the queue; the old limit 1 rejects the second one.
        waiters = [threading.Thread(target=wait_for_the_slot) for _ in range(3)]
        for waiter in waiters:
            waiter.start()
        deadline = time.time() + 60
        while queued_queries("all") < 3:
            assert not waiter_errors, waiter_errors
            assert time.time() < deadline, f"queued queries: {queued_queries('all')}"
            time.sleep(0.1)

        error = node.query_and_get_error(
            "select 1 settings workload='all', workload_admission_timeout_ms=10000"
        )
        assert "Workload 'all' limit `max_waiting_queries` has been reached: 3 of 3" in error, error
    finally:
        node.query("kill query where query_id = 'max_waiting_updated_holder' sync")
        holder.join()
        for waiter in waiters:
            waiter.join()
    assert not waiter_errors, waiter_errors


def test_admission_timeout_query_slot() -> None:
    # One query slot, unlimited waiting queue: a second query must WAIT for the slot (not be
    # rejected). With workload_admission_timeout_ms set it must fail after ~the timeout instead of
    # waiting indefinitely, with the query-slot-specific error.
    node.query(
        """
        create resource query (query);
        create workload all settings max_concurrent_queries=1;
        """
    )

    holder_error: list[str] = []

    def hold_the_slot() -> None:
        try:
            node.query(
                "select sleepEachRow(1) from numbers(30) "
                "settings max_block_size=1, workload='all'",
                query_id="admission_slot_holder",
            )
        except QueryRuntimeException as e:
            holder_error.append(str(e))  # expected: killed at teardown

    holder = threading.Thread(target=hold_the_slot)
    holder.start()
    try:
        # Wait until the holder has acquired the only slot.
        while (
            node.query(
                "select count() from system.processes where query_id = 'admission_slot_holder'"
            ).strip()
            == "0"
        ):
            time.sleep(0.1)

        # The second query waits for the slot and must time out with QUERY_SLOT_ACQUISITION_TIMEOUT.
        start = time.time()
        error = node.query_and_get_error(
            "select count(*) from numbers(100) "
            "settings workload='all', workload_admission_timeout_ms=1000",
            query_id="admission_slot_waiter",
        )
        elapsed = time.time() - start
        assert "QUERY_SLOT_ACQUISITION_TIMEOUT" in error, error
        assert "workload_admission_timeout_ms" in error, error
        assert elapsed < 20, f"admission timeout took too long: {elapsed}s"
    finally:
        node.query("kill query where query_id = 'admission_slot_holder' sync")
        holder.join()


def test_max_queries_per_second() -> None:
    node.query(
        """
        create resource query (query);
        create workload all settings max_queries_per_second=0.5, max_burst_queries=1;
        """
    )

    assert (
        node.query(
            "select max_speed, max_burst from system.scheduler where "
            "resource='query' and type='allocation_rate_limit'"
        )
        == "0.5\t1\n"
    )

    # The bucket admits while it is not in debt: two queries start at once, then one every 2 seconds.
    # The rate is low enough for every query to finish before the bucket recovers, even in slow builds,
    # so the later queries are always throttled.
    start = time.time()
    for _ in range(5):
        node.query("select 1 settings workload='all'")
    elapsed = time.time() - start
    assert elapsed >= 5.5, f"queries were not throttled: {elapsed}s"

    assert (
        int(
            node.query(
                "select throttling_us from system.scheduler where "
                "resource='query' and type='allocation_rate_limit'"
            )
        )
        > 0
    )


def test_metadata_statements_are_exempt() -> None:
    # `production` admits a single query at a time, and its only slot is taken by a long-running query.
    node.query(
        """
        create resource query (query);
        create workload all;
        create workload production in all settings max_concurrent_queries=1;
        create table t (x UInt64) engine=MergeTree order by x;
        """
    )

    def hold_the_slot():
        try:
            node.query(
                "select sleepEachRow(1) from numbers(120) settings max_block_size=1, workload='production'",
                query_id="metadata_slot_holder",
            )
        except QueryRuntimeException:
            pass  # killed at exit

    def run(sql: str) -> None:
        node.query(sql, settings={"workload": "production", "workload_admission_timeout_ms": 1000})

    def run_times_out(sql: str) -> None:
        error = node.query_and_get_error(sql, settings={"workload": "production", "workload_admission_timeout_ms": 1000})
        assert "QUERY_SLOT_ACQUISITION_TIMEOUT" in error, error

    holder = threading.Thread(target=hold_the_slot)
    holder.start()
    try:
        # Presence in system.processes implies the slot was admitted: ProcessList::insert admits before publishing.
        while node.query("select count() from system.processes where query_id = 'metadata_slot_holder'").strip() == "0":
            time.sleep(0.1)
        run_times_out("select 1")

        # Metadata statements are exempt from workload scheduling.
        run("create table t2 (x UInt64) engine=MergeTree order by x")
        run("alter table t2 add column y UInt64")
        run("alter table t2 update y = 1 where 1")
        run("rename table t2 to t3")
        run("truncate table t3")
        run("detach table t3 sync")
        run("attach table t3")
        run("drop table t3 sync")
        run("alter table t drop partition tuple()")
        run("create database db2 engine=Atomic")
        run("drop database db2 sync")
        run("create function f as (x) -> x + 1")
        run("drop function f")
        run("system reload config")

        # Statements that may move a lot of data stay under `workload`.
        run_times_out("create table t2 engine=MergeTree order by x as select 1 as x")
        run_times_out("create table t2 as numbers(10)")
        run_times_out("create view v as select x from t")
        run_times_out("optimize table t final")
        run_times_out("alter table t freeze")
        run_times_out("alter table t attach partition tuple()")
    finally:
        node.query("kill query where query_id = 'metadata_slot_holder' sync")
        holder.join()
        node.query("drop table if exists t sync")
        node.query("drop table if exists t2 sync")
        node.query("drop view if exists v sync")
        node.query("drop function if exists f")
        node.query("drop database if exists db2 sync")
        node.query("drop table if exists t3 sync")
