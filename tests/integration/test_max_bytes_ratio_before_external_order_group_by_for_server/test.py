import uuid

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node_server = cluster.add_instance(
    "node_server",
    main_configs=[
        "config.d/memory_overrides.yaml",
        "config.d/no_memory_tracker_correction.yaml",
    ],
)
node_user = cluster.add_instance(
    "node_user", user_configs=["users.d/memory_overrides.yaml"]
)


sanitizer_build = {}


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        # A server whose RSS is over max_server_memory_usage rejects even the connection
        # handshake, and the tests below drive the nodes to that limit on purpose.
        sanitizer_build["thread"] = node_server.is_built_with_thread_sanitizer()
        sanitizer_build["memory"] = node_server.is_built_with_memory_sanitizer()
        sanitizer_build["address"] = node_server.is_built_with_address_sanitizer()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.mark.parametrize(
    "node",
    [
        pytest.param(node_server, id="server"),
        pytest.param(node_user, id="user"),
    ],
)
def test_max_bytes_ratio_before_external_group_by(node):
    if sanitizer_build["thread"]:
        pytest.skip("TSan build is skipped due to memory overhead")
    if sanitizer_build["memory"]:
        pytest.skip("Memory Sanitizer uses more memory, making precise memory limit testing unreliable")

    # Peak memory usage: 15-16GiB
    query = """
    SELECT
        uniqExact(number::String),
        uniqExact((number,number))
    FROM numbers(100e6) GROUP BY (number%1000)::String FORMAT Null
    """

    settings = {
        "max_memory_usage": "0",
        "max_bytes_before_external_group_by": 0,
        "max_bytes_ratio_before_external_group_by": 0.3,
        # One merge thread: on the coverage build a parallel merge of these states is slower than a serial one.
        "aggregation_memory_efficient_merge_threads": 1,
    }
    node.query(query, settings=settings)

    settings["max_bytes_ratio_before_external_group_by"] = 0
    with pytest.raises(QueryRuntimeException):
        node.query(query, settings=settings)


@pytest.mark.parametrize(
    "node",
    [
        pytest.param(node_server, id="server"),
        pytest.param(node_user, id="user"),
    ],
)
def test_max_bytes_ratio_before_external_sort(node):
    if sanitizer_build["thread"]:
        pytest.skip("TSan build is skipped due to memory overhead")

    # Peak memory usage: 12GiB (each column in ORDER BY eats ~2GiB)
    query = """
    SELECT number FROM numbers(100e6) ORDER BY (
        number::String,
        (number+1)::String,
        (number+2)::String,
        (number+3)::String,
        (number+4)::String
    ) FORMAT Null
    """

    settings = {
        "max_memory_usage": "0",
        "max_bytes_before_external_sort": "1Gi",
        "max_bytes_ratio_before_external_sort": 0.3,
        # The spills are not compressed: LZ4 in sanitizer builds takes most of the query timeout on this much data.
        "temporary_files_codec": "NONE",
    }
    node.query(query, settings=settings)

    settings["max_bytes_before_external_sort"] = 0
    settings["max_bytes_ratio_before_external_sort"] = 0
    with pytest.raises(QueryRuntimeException):
        node.query(query, settings=settings)


@pytest.mark.parametrize(
    "node,limit_follows_rss,query",
    [
        # Peak memory usage: ~14GiB (the `DISTINCT` hash set of 100M unique ~85-byte strings)
        pytest.param(
            node_server,
            True,
            "SELECT count() FROM (SELECT DISTINCT repeat(number::String, 10) AS k FROM numbers(100e6)) FORMAT Null",
            id="server",
        ),
        # Peak memory usage: ~5.7GiB (7M unique 800-byte strings) against a 4GiB user limit. The final merge
        # holds a block of every spilled run at once, so `max_block_size` is pinned to its default.
        pytest.param(
            node_user,
            False,
            "SELECT count() FROM (SELECT DISTINCT repeat(number::String, 100) AS k FROM numbers(10000000, 7000000)) "
            "SETTINGS max_memory_usage_for_user = '4Gi', max_block_size = 65409 FORMAT Null",
            id="user",
        ),
    ],
)
def test_max_bytes_ratio_before_external_distinct(node, limit_follows_rss, query):
    if sanitizer_build["thread"]:
        pytest.skip("TSan build is skipped due to memory overhead")
    if sanitizer_build["memory"]:
        pytest.skip("Memory Sanitizer uses more memory, making precise memory limit testing unreliable")
    if limit_follows_rss and sanitizer_build["address"]:
        # `max_server_memory_usage` is enforced against RSS, and an Address Sanitizer build's RSS
        # carries redzones and quarantined chunks that the memory tracker never sees: the query
        # below was rejected at `current RSS: 3.95 GiB` while its tracked total was 2.65 GiB.
        # The final `DISTINCT` merge legitimately needs about twice the spill threshold, so the
        # remaining 1.3 GiB of headroom is what this build's overhead consumes. The limit cannot
        # be raised to compensate, because the unspilled peak has to stay above it and still fit
        # into the harness's 600 second per-query cap. The user-limit parameter is unaffected:
        # `max_memory_usage_for_user` counts tracked bytes rather than RSS.
        pytest.skip("Address Sanitizer RSS overhead leaves no headroom under max_server_memory_usage")

    settings = {
        "max_memory_usage": "0",
        "max_bytes_before_external_distinct": 0,
        "max_bytes_ratio_before_external_distinct": 0.3,
    }
    node.query(query, settings=settings)

    settings["max_bytes_ratio_before_external_distinct"] = 0
    with pytest.raises(QueryRuntimeException):
        node.query(query, settings=settings)


@pytest.mark.parametrize(
    "node,limit_follows_rss,query",
    [
        # In memory, the set of 100M unique strings of about 85 bytes would take more than 10GiB.
        pytest.param(
            node_server,
            True,
            "SELECT count() FROM numbers(10) WHERE repeat(toString(number), 10) "
            "IN (SELECT repeat(number::String, 10) FROM numbers(100e6)) FORMAT Null",
            id="server",
        ),
        # In memory, the set of 7M unique strings of about 700 bytes would take more than 4GiB,
        # against a 4GiB user limit.
        pytest.param(
            node_user,
            False,
            "SELECT count() FROM numbers(10) WHERE repeat(toString(number), 100) "
            "IN (SELECT repeat(number::String, 100) FROM numbers(7000000)) "
            "SETTINGS max_memory_usage_for_user = '4Gi' FORMAT Null",
            id="user",
        ),
    ],
)
def test_max_bytes_ratio_before_external_set(node, limit_follows_rss, query):
    if sanitizer_build["thread"]:
        pytest.skip("TSan build is skipped due to memory overhead")
    if sanitizer_build["memory"]:
        pytest.skip("Memory Sanitizer uses more memory, making precise memory limit testing unreliable")
    if limit_follows_rss and sanitizer_build["address"]:
        # `max_server_memory_usage` is enforced against RSS, and an Address Sanitizer build's RSS
        # carries redzones and quarantined chunks that the memory tracker never sees, so the set on
        # disk has no headroom left.
        pytest.skip("Address Sanitizer RSS overhead leaves no headroom under max_server_memory_usage")

    query_id = str(uuid.uuid4())
    settings = {
        "max_memory_usage": "0",
        "max_bytes_before_external_set": 0,
        "max_bytes_ratio_before_external_set": 0.3,
        # The adaptive set keeps 16-byte fingerprints of the strings, which stay far below the limits, so only
        # the ordinary set needs the external memory that the test checks.
        "enable_adaptive_set": 0,
    }
    node.query(query, settings=settings, query_id=query_id)
    node.query("SYSTEM FLUSH LOGS query_log")
    assert node.query(
        "SELECT ProfileEvents['SetsSpilledToDisk'] FROM system.query_log "
        f"WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    ) == "1\n"

    settings["max_bytes_ratio_before_external_set"] = 0
    with pytest.raises(QueryRuntimeException):
        node.query(query, settings=settings)
