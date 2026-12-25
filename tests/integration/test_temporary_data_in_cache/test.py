# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name

import fnmatch

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

MB = 1024 * 1024

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/storage_configuration.xml"],
    tmpfs=["/test_tmp_data_in_cache_local_disk:size=50M", "/test_tmp_data_in_cache_tiny_local_cache:size=12M"],
    # With a distributed plan a failed spill frees less space in the cache than the test expects.
    use_make_distributed_plan=False,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_cache_evicted_by_temporary_data(start_cluster):
    q = node.query
    get_free_space = lambda: int(
        q(
            "SELECT free_space FROM system.disks WHERE name = 'tiny_local_cache_local_disk'"
        ).strip()
    )
    get_cache_size = lambda: int(
        q("SELECT sum(size) FROM system.filesystem_cache").strip()
    )

    dump_debug_info = lambda: "\n".join(
        [
            ">>> filesystem_cache <<<",
            q("SELECT * FROM system.filesystem_cache FORMAT Vertical"),
            ">>> remote_data_paths <<<",
            q("SELECT * FROM system.remote_data_paths FORMAT Vertical"),
            ">>> tiny_local_cache_local_disk <<<",
            q(
                "SELECT * FROM system.disks WHERE name = 'tiny_local_cache_local_disk' FORMAT Vertical"
            ),
        ]
    )

    q("SYSTEM CLEAR FILESYSTEM CACHE")
    q("DROP TABLE IF EXISTS t1 SYNC")

    assert get_cache_size() == 0, dump_debug_info()
    assert get_free_space() > 8 * MB, dump_debug_info()

    # Codec is NONE to make cache size predictable
    q(
        "CREATE TABLE t1 (x UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'tiny_local_cache'"
    )
    q("INSERT INTO t1 SELECT number FROM numbers(1024 * 1024)")

    # To be sure that nothing is reading the cache and entries for t1 can be evited
    q("OPTIMIZE TABLE t1 FINAL")
    q("SYSTEM STOP MERGES t1")

    for test_case in [
        {
            "query": "SELECT ignore(*) FROM numbers(10 * 1024 * 1024) ORDER BY sipHash64(number)",
            "settings": {
                "max_bytes_before_external_sort": "4M",
                "max_bytes_ratio_before_external_sort": 0,
            },
        },
        {
            "query": "SELECT sipHash64(number), groupArray(number) FROM numbers(10 * 1024 * 1024) GROUP BY sipHash64(number)",
            "settings": {
                "max_bytes_before_external_group_by": "4M",
                "max_bytes_ratio_before_external_group_by": 0,
            },
        },
        {
            # The random strings are unique (no deduplication) and incompressible, so the spilled runs
            # occupy real disk space.
            "query": "SELECT ignore(*) FROM (SELECT DISTINCT randomPrintableASCII(96) FROM numbers(1024 * 1024))",
            "settings": {
                "max_bytes_before_external_distinct": "6M",
                "max_bytes_ratio_before_external_distinct": 0,
                # The spill triggers on the tracked query memory, so the thread-local untracked buffers
                # must be flushed; a single thread keeps the first spilled run a predictable few MB.
                "max_untracked_memory": 0,
                "max_threads": 1,
            },
        },
        {
            # The keys of the set are unique and incompressible on disk (the hashes of random strings), so its
            # runs occupy real disk space.
            "query": "SELECT count() FROM numbers(10) WHERE toString(number) IN (SELECT randomPrintableASCII(96) FROM numbers(1024 * 1024))",
            "settings": {
                "max_bytes_before_external_set": "6M",
                "max_bytes_ratio_before_external_set": 0,
                # The spill triggers on the tracked query memory, so the thread-local untracked buffers must
                # be flushed; a single thread keeps the runs a predictable few MB.
                "max_untracked_memory": 0,
                "max_threads": 1,
            },
        },
        {
            "query": "SELECT * FROM numbers(10 * 1024 * 1024) t1 JOIN numbers(10 * 1024 * 1024) t2 USING number",
            "settings": {
                "max_bytes_in_join": "4M",
                "join_algorithm": "partial_merge",
            },
        },
        {
            "query": "SELECT * FROM numbers(10 * 1024 * 1024) t1 JOIN numbers(10 * 1024 * 1024) t2 USING number",
            "settings": {
                # Spilling is driven by the byte threshold; `max_bytes_in_join` is a hard cap.
                "max_bytes_before_external_join": "8M",
                "join_algorithm": "grace_hash",
            },
        },
    ]:
        # Read some data to fill the cache
        q("SELECT sum(x) FROM t1 SETTINGS use_statistics_for_sum_avg_aggregation = 0")

        cache_size_with_t1 = get_cache_size()
        assert cache_size_with_t1 > 8 * MB, dump_debug_info()

        # Almost all disk space is occupied by t1 cache
        free_space_with_t1 = get_free_space()
        assert free_space_with_t1 < 4 * MB, dump_debug_info()

        # Try to sort the table, but fail because of lack of disk space
        with pytest.raises(QueryRuntimeException) as exc:
            q(
                test_case["query"],
                settings={
                    "temporary_files_codec": "ZSTD",
                    **test_case["settings"],
                },
            )
        assert fnmatch.fnmatch(
            str(exc.value), "*Failed to reserve * for temporary file*"
        ), exc.value

        # Some data evicted from cache by temporary data
        cache_size_after_eviction = get_cache_size()
        assert cache_size_after_eviction < cache_size_with_t1, dump_debug_info()

        # Disk space freed, at least 3 MB, because temporary data tried to write 4 MB
        assert get_free_space() > free_space_with_t1 + 3 * MB, dump_debug_info()

    # Read some data to fill the cache again
    q("SELECT avg(x) FROM t1 SETTINGS use_statistics_for_sum_avg_aggregation = 0")

    cache_size_with_t1 = get_cache_size()
    assert cache_size_with_t1 > 8 * MB, dump_debug_info()

    # Almost all disk space is occupied by t1 cache
    free_space_with_t1 = get_free_space()
    assert free_space_with_t1 < 4 * MB, dump_debug_info()

    node.http_query(
        "SELECT randomPrintableASCII(1024) FROM numbers(8 * 1024) FORMAT TSV",
        params={"buffer_size": 0, "http_wait_end_of_query": 1},
    )

    assert get_free_space() > free_space_with_t1 + 3 * MB, dump_debug_info()

    # not enough space for buffering 32 MB
    with pytest.raises(Exception) as exc:
        node.http_query(
            "SELECT randomPrintableASCII(1024) FROM numbers(32 * 1024) FORMAT TSV",
            params={"buffer_size": 0, "http_wait_end_of_query": 1},
        )
    assert fnmatch.fnmatch(
        str(exc.value), "*Failed to reserve * for temporary file*"
    ), exc.value

    q("DROP TABLE IF EXISTS t1 SYNC")
