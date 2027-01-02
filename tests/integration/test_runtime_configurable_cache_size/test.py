import os
import time

import pytest

from helpers.cluster import ClickHouseCluster

# Tests that sizes of in-memory caches (mark / uncompressed / index mark / index uncompressed / mmapped file / query cache) can be changed
# at runtime (issue #51085). This file tests only the query cache (which uses the TTL cache policy).

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/default.xml"],
    stay_alive=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = os.path.join(SCRIPT_DIR, "configs")


def test_query_cache_size_is_runtime_configurable(start_cluster):
    node.query("SYSTEM CLEAR QUERY CACHE")

    # The initial config allows at most two query cache entries but we don't mind
    node.query("SELECT 1 SETTINGS use_query_cache = 1, query_cache_ttl = 1")

    time.sleep(2)
    # At this point, the query cache contains one entry and it is stale

    res = node.query(
        "SELECT count(*) FROM system.query_cache",
    )
    assert res == "1\n"

    # switch to a config with a maximum query cache size of _0_
    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "empty_query_cache.xml"),
        "/etc/clickhouse-server/config.d/default.xml",
    )

    node.query("SYSTEM RELOAD CONFIG")

    # A query cache with a zero limit can not store entries, so the existing entries are dropped on reload.
    res = node.query(
        "SELECT count(*) FROM system.query_cache",
    )
    assert res == "0\n"

    # The 'SELECT 2' result cannot be added according to the config.
    node.query("SELECT 2 SETTINGS use_query_cache = 1, query_cache_ttl = 1")
    res = node.query(
        "SELECT count(*) FROM system.query_cache",
    )
    assert res == "0\n"

    # The new maximum cache size is respected when more queries run
    node.query("SELECT 3 SETTINGS use_query_cache = 1, query_cache_ttl = 1")
    res = node.query(
        "SELECT count(*) FROM system.query_cache",
    )
    assert res == "0\n"

    # Restore the original config
    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "default.xml"),
        "/etc/clickhouse-server/config.d/default.xml",
    )

    node.query("SYSTEM RELOAD CONFIG")

    # It is possible to insert entries again
    node.query("SELECT 4 SETTINGS use_query_cache = 1, query_cache_ttl = 1")
    res = node.query(
        "SELECT count(*) FROM system.query_cache",
    )
    assert res == "1\n"


def test_query_plan_cache_size_is_runtime_configurable(start_cluster):
    node.query("SYSTEM DROP QUERY PLAN CACHE")

    node.query("DROP TABLE IF EXISTS test_query_plan_cache")
    node.query("CREATE TABLE test_query_plan_cache (id UInt64) ENGINE=MergeTree ORDER BY id")
    node.query("INSERT INTO test_query_plan_cache VALUES (1), (2), (3)")

    node.query(
        "SELECT * FROM test_query_plan_cache WHERE id = 1 SETTINGS enable_query_plan_cache = 1, allow_experimental_analyzer = 1 FORMAT Null"
    )
    node.query(
        "SELECT * FROM test_query_plan_cache WHERE id = 2 SETTINGS enable_query_plan_cache = 1, allow_experimental_analyzer = 1 FORMAT Null"
    )

    res = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'QueryPlanCacheEntries'",
    )
    assert res == "2\n"

    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "empty_query_plan_cache.xml"),
        "/etc/clickhouse-server/config.d/default.xml",
    )

    node.query("SYSTEM RELOAD CONFIG")

    res = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'QueryPlanCacheEntries'",
    )
    assert res == "0\n"

    node.query(
        "SELECT * FROM test_query_plan_cache WHERE id = 3 SETTINGS enable_query_plan_cache = 1, allow_experimental_analyzer = 1 FORMAT Null"
    )
    res = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'QueryPlanCacheEntries'",
    )
    assert res == "0\n"

    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "default.xml"),
        "/etc/clickhouse-server/config.d/default.xml",
    )

    node.query("SYSTEM RELOAD CONFIG")

    node.query(
        "SELECT * FROM test_query_plan_cache WHERE id = 1 SETTINGS enable_query_plan_cache = 1, allow_experimental_analyzer = 1 FORMAT Null"
    )
    res = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'QueryPlanCacheEntries'",
    )
    assert res == "1\n"


def test_cache_size_capped_by_ram_ratio(start_cluster):
    """
    Test that cache sizes are capped by `cache_size_to_ram_max_ratio * RAM` when config
    is reloaded with oversized values.
    """
    oversized_cache_size = 1098437885952000  # 999 TiB - much larger than any real machine's RAM

    node.query("SYSTEM CLEAR MARK CACHE")
    node.query("SYSTEM CLEAR QUERY CACHE")

    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "oversized_caches.xml"),
        "/etc/clickhouse-server/config.d/oversized_caches.xml",
    )
    node.query("SYSTEM RELOAD CONFIG")

    try:
        mark_cache_size = int(
            node.query(
                "SELECT toUInt64(value) FROM system.server_settings WHERE name = 'mark_cache_size'"
            ).strip()
        )
        assert mark_cache_size < oversized_cache_size, (
            f"mark_cache_size was not capped: got {mark_cache_size}, expected < {oversized_cache_size}"
        )

        query_cache_size = int(
            node.query(
                "SELECT toUInt64(value) FROM system.server_settings WHERE name = 'query_cache.max_size_in_bytes'"
            ).strip()
        )
        assert query_cache_size < oversized_cache_size, (
            f"query_cache.max_size_in_bytes was not capped: got {query_cache_size}, expected < {oversized_cache_size}"
        )
    finally:
        node.exec_in_container(
            ["rm", "-f", "/etc/clickhouse-server/config.d/oversized_caches.xml"]
        )
        node.query("SYSTEM RELOAD CONFIG")


def test_cache_max_entries_reported_after_reload(start_cluster):
    """
    Test that `system.server_settings` and `getServerSetting` report the cache entry limits
    that are in force after the config is reloaded.
    """
    expected = {
        "query_cache.max_entries": "7",
        "query_cache.max_entry_size_in_bytes": "7007",
        "parquet_metadata_cache_max_entries": "701",
        "vector_similarity_index_cache_max_entries": "702",
        "text_index_tokens_cache_max_entries": "703",
        "text_index_header_cache_max_entries": "704",
        "text_index_postings_cache_max_entries": "705",
    }

    node.copy_file_to_container(
        os.path.join(CONFIG_DIR, "reload_max_entries.xml"),
        "/etc/clickhouse-server/config.d/reload_max_entries.xml",
    )
    node.query("SYSTEM RELOAD CONFIG")

    try:
        for name, value in expected.items():
            res = node.query(
                f"SELECT value, changeable_without_restart FROM system.server_settings WHERE name = '{name}'"
            )
            assert res == f"{value}\tYes\n", f"{name}: {res!r}"

            res = node.query(
                f"SELECT toString(getServerSetting('{name.replace('.', '_')}'))"
            )
            assert res == f"{value}\n", f"getServerSetting({name}): {res!r}"
    finally:
        node.exec_in_container(
            ["rm", "-f", "/etc/clickhouse-server/config.d/reload_max_entries.xml"]
        )
        node.query("SYSTEM RELOAD CONFIG")
