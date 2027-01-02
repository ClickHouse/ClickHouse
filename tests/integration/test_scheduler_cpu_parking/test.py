# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.mock_servers import start_s3_mock

S3_MOCK_PORT = "8088"

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    stay_alive=True,
    main_configs=[
        "configs/00_cpu_slot_parking.xml",
    ],
    with_zookeeper=True,
    with_minio=True,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def init_broken_s3(start_cluster):
    yield start_s3_mock(cluster, "broken_s3", S3_MOCK_PORT)


@pytest.fixture(scope="function")
def broken_s3(init_broken_s3):
    init_broken_s3.reset()
    yield init_broken_s3


@pytest.fixture(scope="function", autouse=True)
def clear_workloads_and_resources():
    node.query(
        """
        drop workload if exists a;
        drop workload if exists b;
        drop workload if exists all;
        drop resource if exists cpu;
    """
    )
    yield


@pytest.fixture(scope="function")
def with_custom_config(request):
    for name, server_settings in request.param.items():
        inst = cluster.instances[name]
        xml = "".join(f"<{k}>{v}</{k}>" for k, v in server_settings.items())
        inst.exec_in_container(
            [
                "bash",
                "-c",
                f"echo '<clickhouse>{xml}</clickhouse>' > /etc/clickhouse-server/config.d/99-custom_config.xml",
            ]
        )
        inst.query("system reload config")
    yield
    for name, server_settings in request.param.items():
        inst = cluster.instances[name]
        inst.exec_in_container(
            ["bash", "-c", "rm -f /etc/clickhouse-server/config.d/99-custom_config.xml"]
        )
        inst.query("system reload config")


def get_profile_event(query_id, profile_event):
    return int(
        node.query(
            f"select ProfileEvents['{profile_event}'] from system.query_log where current_database = currentDatabase() and query_id = '{query_id}' and type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
        )
    )


def setup_cpu_workload():
    # Binding the `cpu` resource to master+worker threads routes the query's CPU slots through
    # the workload scheduler (CPULeaseAllocation). Parking only happens on that path.
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads=8;
    """
    )


def create_throttled_table():
    node.query("drop table if exists park_data sync")
    node.query(
        "create table park_data (key UInt64, value String) engine=MergeTree order by key"
    )
    # Poorly-compressible payload so the on-disk bytes are real and the read-bandwidth
    # throttler actually sleeps -- that sleep is what parks the CPU lease.
    node.query(
        "insert into park_data select number, randomPrintableASCII(150) from numbers(300000)"
    )


# A low local read bandwidth forces `Throttler::sleep` on the pipeline thread while it holds a CPU lease,
# which parks the lease (releasing the CPU slot) and unparks it on wakeup. `cityHash64` reads the whole
# column (`length` reads only its size subcolumn), the `read` method charges the throttler for page cache
# hits too, and `max_threads = 1` leaves no idle worker, so the throttler is the only park site reached.
THROTTLED_QUERY = (
    "select sum(cityHash64(value)) from park_data "
    "settings workload = 'all', max_local_read_bandwidth = 8000000, max_threads = 1, "
    "local_filesystem_read_method = 'read'"
)


def test_parking_fires_on_throttled_read():
    setup_cpu_workload()
    create_throttled_table()
    query_id = "cpu_parking_on"
    node.query(THROTTLED_QUERY, query_id=query_id)
    node.query("system flush logs")
    slept_us = get_profile_event(query_id, "QueryLocalReadThrottlerSleepMicroseconds")
    assert slept_us > 0, f"expected the read to be throttled, slept {slept_us} us"
    parks = get_profile_event(query_id, "ConcurrencyControlParks")
    unparks = get_profile_event(query_id, "ConcurrencyControlUnparks")
    # The throttled read sleeps repeatedly, so the lease parks and unparks many times.
    assert parks > 0, f"expected parks > 0, got {parks}"
    assert unparks > 0, f"expected unparks > 0, got {unparks}"
    # Every park is matched by exactly one unpark within the query.
    assert parks == unparks, f"parks={parks} != unparks={unparks}"


# A self-`remote` read makes the coordinator's single (max_threads=1) pipeline thread wait on an
# async socket. That wait happens inside PollingQueue's epoll section, which is a different park
# site from the throttled-local-read test above (Throttler::sleep): it is the single-thread
# async-wait path, where the executor blocks in `ExecutorTasks::tryGetTask` while holding a lease.
# Throttling the remote side's local read keeps the async wait long enough to park repeatedly.
ASYNC_REMOTE_QUERY = (
    "select sum(length(value)) from remote('127.0.0.2', currentDatabase(), park_data) "
    "settings workload = 'all', max_threads = 1, async_socket_for_remote = 1, "
    "async_query_sending_for_remote = 1, max_local_read_bandwidth = 4000000"
)


def test_parking_fires_on_single_thread_async_remote_wait():
    setup_cpu_workload()
    create_throttled_table()
    query_id = "cpu_parking_async_remote"
    node.query(ASYNC_REMOTE_QUERY, query_id=query_id)
    node.query("system flush logs")
    parks = get_profile_event(query_id, "ConcurrencyControlParks")
    unparks = get_profile_event(query_id, "ConcurrencyControlUnparks")
    # The coordinator's single thread waits on the remote socket (async) via PollingQueue while
    # holding a CPU lease, so the lease parks and unparks. This exercises the max_threads=1
    # single-thread async-wait path, not the multi-thread idle wait.
    assert parks > 0, f"expected parks > 0, got {parks}"
    assert unparks > 0, f"expected unparks > 0, got {unparks}"
    assert parks == unparks, f"parks={parks} != unparks={unparks}"


# Reproduce the #95727 idle-worker park deterministically and cheaply. A parallel `numbers_mt`
# branch keeps several workers busy long enough to be spawned; a serial `numbers` branch (a single
# stream) then sleeps for a few seconds while those workers have no task, so they sleep in
# `ExecutorTasks::tryGetTask` -- the idle wait -- and park. The sleeps make the idle phase long in
# wall-clock time rather than row count, so it is hardware-independent and fast under any sanitizer
# (a large window query was either flaky on fast CI or timed out under msan). No table/throttle/
# async/cache path is touched, so the only park site reached is the idle wait, isolating that guard.
# The outer `sum` reads the sleep column: under `count()` the analyzer drops it and nothing sleeps.
IDLE_WORKER_QUERY = (
    "select sum(s) from ("
    "  select sleepEachRow(0.2) as s from numbers_mt(80)"
    "  union all"
    "  select sleepEachRow(0.5) as s from numbers(10)"
    ") settings workload = 'all', max_threads = 8, max_block_size = 1"
)


def test_parking_fires_on_idle_worker():
    setup_cpu_workload()
    query_id = "cpu_parking_idle"
    node.query(IDLE_WORKER_QUERY, query_id=query_id)
    node.query("system flush logs")
    sleeps = get_profile_event(query_id, "SleepFunctionCalls")
    assert sleeps == 90, f"expected 90 sleep calls, got {sleeps}"
    parks = get_profile_event(query_id, "ConcurrencyControlParks")
    unparks = get_profile_event(query_id, "ConcurrencyControlUnparks")
    # Workers idle during the serial sleep phase park via the idle wait (#95727), so parking fires
    # even with no I/O throttling or async wait involved.
    assert parks > 0, f"expected parks > 0, got {parks}"
    assert unparks > 0, f"expected unparks > 0, got {unparks}"
    assert parks == unparks, f"parks={parks} != unparks={unparks}"


@pytest.mark.parametrize(
    "with_custom_config",
    [
        pytest.param(
            {"node": {"cpu_slot_parking": "false"}},
            id="cpu-slot-parking-disabled",
        )
    ],
    indirect=True,
)
def test_parking_disabled_no_parks(with_custom_config):
    setup_cpu_workload()
    create_throttled_table()
    query_id = "cpu_parking_off"
    node.query(THROTTLED_QUERY, query_id=query_id)
    node.query("system flush logs")
    slept_us = get_profile_event(query_id, "QueryLocalReadThrottlerSleepMicroseconds")
    assert slept_us > 0, f"expected the read to be throttled, slept {slept_us} us"
    # With cpu_slot_parking disabled the executor never publishes the lease, so the same
    # throttled read must not park at all (zero-overhead-when-off gate).
    assert get_profile_event(query_id, "ConcurrencyControlParks") == 0


def test_parked_query_still_renews_cpu_slot():
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads = 1;
        create workload a in all;
        create workload b in all;
    """
    )
    node.query("drop table if exists parking_set_data sync")
    node.query(
        "create table parking_set_data (key UInt64, s String) engine = MergeTree order by key"
    )
    node.query(
        "insert into parking_set_data select number, randomPrintableASCII(100) from numbers(30000)"
    )

    # Query `a` parks its CPU slot on every throttled read while it builds the set, then runs on CPU for seconds.
    # `read` throttles page cache hits too (`pread` skips them), so the parks do not depend on the disk speed.
    query_a = (
        "select count() from numbers(600000000) where cityHash64(number) not in (select cityHash64(s) from parking_set_data) "
        "settings workload = 'a', max_threads = 1, max_local_read_bandwidth = 1000000, "
        "max_read_buffer_size_local_fs = 4096, local_filesystem_read_method = 'read'"
    )

    errors_a = []

    def run_query_a():
        try:
            node.query(query_a, query_id="parking_a", timeout=300)
        except Exception as e:
            errors_a.append(str(e))

    thread_a = threading.Thread(target=run_query_a)
    thread_a.start()
    try:
        deadline = time.monotonic() + 120
        while True:
            rows = node.query(
                "select read_rows from system.processes where query_id = 'parking_a'"
            ).strip()
            if rows and int(rows) > 30000:
                break
            assert time.monotonic() < deadline, "query a did not build its set in time"
            time.sleep(0.05)

        node.query(
            "select count() from numbers(10000000) where cityHash64(number) % 3 = 0 settings workload = 'b', max_threads = 1",
            query_id="parking_b",
        )
        # `b` must have competed with a running `a`, or its short wait proves nothing
        assert (
            node.query("select count() from system.processes where query_id = 'parking_a'").strip() == "1"
        ), "query a stopped before query b finished"
    finally:
        node.query("kill query where query_id = 'parking_a' sync")
        thread_a.join()
    assert all("QUERY_WAS_CANCELLED" in e for e in errors_a), errors_a
    node.query("system flush logs")

    parks = int(
        node.query(
            "select ProfileEvents['ConcurrencyControlParks'] from system.query_log where query_id = 'parking_a' and type != 'QueryStart' "
            "order by query_start_time_microseconds desc limit 1"
        )
    )
    wait_us = get_profile_event("parking_b", "ConcurrencyControlWaitMicroseconds")
    print(f"parks of a: {parks}, CPU slot wait of b: {wait_us} us")

    assert parks > 100, f"expected parks > 100, got {parks}"
    # `a` has to renew its slot every 10 ms of CPU, so `b` waits about its own CPU time (up to ~0.5 s under sanitizers),
    # not a quantum per park of `a` (~5 s)
    assert (
        wait_us < 2000000
    ), f"query in workload b waited {wait_us} us for a CPU slot held by a query that parked {parks} times"


# With the adaptive timeouts, the first attempt of a request times out before the stall of the S3 mock ends.
def s3_disk(host, path):
    return (
        f"disk(type = s3, endpoint = 'http://{host}/root/data/{path}/', access_key_id = '{minio_access_key}', "
        f"secret_access_key = '{minio_secret_key}', use_adaptive_timeouts = 0)"
    )


def setup_single_cpu_slot_workload():
    node.query(
        """
        create resource cpu (master thread, worker thread);
        create workload all settings max_concurrent_threads = 1;
    """
    )


# Query `a` waits for S3 for 10 seconds, and query `b` has to get the only CPU slot in that time.
# The answer to the read has to be the last one of the `count` slow answers.
def check_slow_read_gives_slot_away(
    broken_s3, query_a, expected, query_id, after_bytes=None, count=1
):
    broken_s3.setup_slow_get_answers(
        timeout=10, count=count, after_bytes=after_bytes
    )

    results_a = []
    thread_a = threading.Thread(
        target=lambda: results_a.append(node.query(query_a, query_id=query_id))
    )
    thread_a.start()
    try:
        deadline = time.monotonic() + 60
        while (
            node.query(
                f"select count() from system.processes where query_id = '{query_id}' and ProfileEvents['S3GetObject'] > 0"
            ).strip()
            != "1"
        ):
            assert time.monotonic() < deadline, "query a did not send its S3 request"
            time.sleep(0.05)

        # The first quantum does not need a free slot, so this has to run for many of them
        node.query(
            "select count() from numbers(30000000) where cityHash64(number) % 3 = 0 settings workload = 'all', max_threads = 1"
        )
        assert (
            node.query(
                f"select count() from system.processes where query_id = '{query_id}'"
            ).strip()
            == "1"
        ), "query b had to wait for the S3 read of query a"
    finally:
        thread_a.join()
    assert results_a == [expected]


@pytest.mark.parametrize(
    "prefetch, after_bytes",
    [
        pytest.param(1, None, id="prefetch"),
        pytest.param(0, None, id="no_prefetch"),
        # Just after the first read of 65536 bytes, so that the read that stalls has a part of its data already
        pytest.param(0, 66000, id="no_prefetch_stall_in_body"),
    ],
)
def test_slow_s3_read_gives_slot_away(broken_s3, prefetch, after_bytes):
    setup_single_cpu_slot_workload()
    node.query("drop table if exists slow_s3_data sync")
    node.query(
        "create table slow_s3_data (key UInt64, value UInt64) engine = MergeTree order by key "
        f"settings disk = {s3_disk('resolver:' + S3_MOCK_PORT, 'slow_s3_data')}, min_bytes_for_wide_part = 0"
    )
    node.query(
        "insert into slow_s3_data select number, rand64() from numbers(100000)"
    )

    query_a = (
        "select sum(cityHash64(value)) from slow_s3_data settings workload = 'all', max_threads = 1, "
        f"remote_filesystem_read_prefetch = {prefetch}, allow_prefetched_read_pool_for_remote_filesystem = 0, "
        "max_read_buffer_size_remote_fs = 65536"
    )
    # Also loads the marks, so that the first request of the next run is for the data
    expected = node.query(query_a)
    query_id = f"slow_s3_read_{prefetch}_{after_bytes}_{time.monotonic_ns()}"
    check_slow_read_gives_slot_away(
        broken_s3, query_a, expected, query_id, after_bytes
    )


def test_slow_s3_positioned_read_gives_slot_away(broken_s3):
    setup_single_cpu_slot_workload()

    def table_function(host):
        return (
            f"s3('http://{host}/root/data/slow_s3_positioned.parquet', '{minio_access_key}', '{minio_secret_key}', "
            "'Parquet', 'key UInt64, value UInt64')"
        )

    node.query(
        f"insert into function {table_function('minio1:9001')} "
        "select number as key, rand64() as value from numbers(10000) settings s3_truncate_on_insert = 1"
    )

    # The footer is read with `readBigAt`, from the prefetch of the whole object
    query_a = (
        f"select sum(cityHash64(value)) from {table_function('resolver:' + S3_MOCK_PORT)} "
        "settings workload = 'all', max_threads = 1, remote_filesystem_read_prefetch = 1, "
        "use_parquet_metadata_cache = 0, use_page_cache_for_object_storage = 0, s3_use_adaptive_timeouts = 0"
    )
    expected = node.query(query_a)
    query_id = f"slow_s3_positioned_read_{time.monotonic_ns()}"
    # The first slow answer is the one to the `HEAD` request for the object
    check_slow_read_gives_slot_away(broken_s3, query_a, expected, query_id, count=2)


@pytest.mark.parametrize("cache", ["none", "filesystem_cache", "page_cache"])
def test_received_data_does_not_park(cache):
    setup_cpu_workload()
    disk = s3_disk("minio1:9001", f"received_data_{cache}")
    if cache == "filesystem_cache":
        disk = f"disk(type = cache, path = 'received_data', max_size = '100Mi', disk = {disk})"
    node.query("drop table if exists received_data sync")
    # A compact part that is read in small pieces
    node.query(
        f"create table received_data (k UInt64, v UInt64) engine = MergeTree order by k settings disk = {disk}, "
        "index_granularity = 256, min_bytes_for_wide_part = 10737418240, min_bytes_for_full_part_storage = 0, "
        "compact_parts_max_granules_to_buffer = 1"
    )
    node.query("insert into received_data select number, number from numbers(100000)")

    # A full queue of result blocks parks too, so `max_block_size` keeps the number of blocks small
    query = (
        "select v, k from received_data format Null settings workload = 'all', max_threads = 1, max_block_size = 65409, "
        "remote_filesystem_read_prefetch = 0, page_cache_block_size = 4096, "
        f"use_page_cache_for_disks_without_file_cache = {int(cache == 'page_cache')}"
    )
    if cache != "none":
        node.query(query)
    query_id = f"received_data_{cache}_{time.monotonic_ns()}"
    node.query(query, query_id=query_id)
    node.query("system flush logs query_log")

    reads = get_profile_event(query_id, "RemoteFSUnprefetchedReads")
    parks = get_profile_event(query_id, "ConcurrencyControlParks")
    requests = get_profile_event(query_id, "S3GetObject")
    print(f"reads: {reads}, parks: {parks}, S3 requests: {requests}")

    assert reads > 100, f"expected reads > 100, got {reads}"
    assert (requests > 0) == (cache == "none"), f"S3 requests: {requests}"
    # With a cache, nothing waits for the storage. Without one, a read can really wait for the network,
    # about once per piece of 32 KB that MinIO sends at most.
    max_parks = 40 if cache == "none" else 10
    assert parks <= max_parks, f"{parks} parks for {reads} reads"
