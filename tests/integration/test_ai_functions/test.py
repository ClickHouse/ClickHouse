"""
Integration tests for AI function execution paths.

Tests the row-processing loop against a mock OpenAI-compatible HTTP server
for aiGenerate, aiClassify, aiFilter, aiExtract, aiTranslate, and (via a mock
Cohere-shaped rerank endpoint) aiRelevance.
"""

import json
import os
import time
import typing
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

MOCK_PORT = 18123
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    stay_alive=True,
    user_configs=[
        "configs/allow_experimental_ai_relevance.xml",
        "configs/users.d/disable_ai_call_result_cache.xml",
    ],
    main_configs=["configs/custom_headers.xml"],
)


def run_mock_server():
    instance.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "mock_ai_server.py"),
        "/mock_ai_server.py",
    )
    instance.exec_in_container(
        [
            "bash",
            "-c",
            "python3 /mock_ai_server.py > /var/log/clickhouse-server/mock_ai_server.log 2>&1",
        ],
        detach=True,
        user="root",
    )
    try:
        wait_condition(
            lambda: instance.exec_in_container(
                ["curl", "-s", f"http://localhost:{MOCK_PORT}/health"],
                nothrow=True,
            ),
            lambda r: r == "OK",
            max_attempts=40,
            delay=0.5,
        )
    except Exception as e:
        log = instance.exec_in_container(
            ["cat", "/var/log/clickhouse-server/mock_ai_server.log"],
            nothrow=True,
        )
        raise RuntimeError(
            f"Mock AI server failed to become ready. Server log:\n{log}"
        ) from e


def unique_query_id(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def get_profile_events(query_id, query_type="QueryFinish"):
    """AI counters from `system.query_log`. A query that threw logs `ExceptionWhileProcessing`
    rather than `QueryFinish`, so the throwing paths pass that type explicitly."""
    instance.query("SYSTEM FLUSH LOGS")
    result = instance.query(f"""
        SELECT
            ProfileEvents['AIAPICalls'] AS api_calls,
            ProfileEvents['AIInputTokens'] AS input_tokens,
            ProfileEvents['AIOutputTokens'] AS output_tokens,
            ProfileEvents['AIRerankUnits'] AS rerank_units,
            ProfileEvents['AIRowsProcessed'] AS rows_processed,
            ProfileEvents['AIRowsSkipped'] AS rows_skipped,
            ProfileEvents['AICacheReadTokens'] AS cache_read_tokens,
            ProfileEvents['AICacheWriteTokens'] AS cache_write_tokens,
            ProfileEvents['AIRequestMicroseconds'] AS request_us,
            ProfileEvents['AIRetryBackoffMicroseconds'] AS retry_backoff_us,
            ProfileEvents['AICallResultCacheHits'] AS cache_hits,
            ProfileEvents['AICallResultCacheMisses'] AS cache_misses,
            ProfileEvents['AICallResultCacheEvictions'] AS evictions,
            peak_threads_usage AS peak_threads
        FROM system.query_log
        WHERE query_id = '{query_id}' AND type = '{query_type}'
        LIMIT 1
        FORMAT JSONEachRow
        """).strip()
    assert (
        result
    ), f"no system.query_log row found for query_id={query_id} type={query_type}"
    return json.loads(result)


@pytest.fixture(scope="module")
def started_cluster() -> typing.Generator[ClickHouseCluster, None, None]:
    try:
        cluster.start()
        run_mock_server()

        instance.query(
            f"CREATE NAMED COLLECTION ai_mock AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint whose structured reply has every field `null`.
        instance.query(
            f"CREATE NAMED COLLECTION ai_mock_null_fields AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions_null_fields', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint that always replies with plain text, ignoring `response_format`, as a
        # model/gateway that doesn't support structured output would.
        instance.query(
            f"CREATE NAMED COLLECTION ai_mock_no_structured_output AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions_no_structured_output', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint whose structured reply starts with whitespace.
        instance.query(
            f"CREATE NAMED COLLECTION ai_mock_leading_whitespace AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions_leading_whitespace', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Slow endpoints, used to observe how many requests an AI function has in flight at once.
        instance.query(
            f"CREATE NAMED COLLECTION ai_slow AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/slow', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_hang AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/hang', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_jitter AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/jitter', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed_slow AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings_slow', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_error AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/error', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint returning a billed `200` whose body has no usable `choices`.
        instance.query(
            f"CREATE NAMED COLLECTION ai_no_choices AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/no_choices', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Anthropic endpoint returning a billed `200` with no `content` array.
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_no_content AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/no_content', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint returning a deterministic HTTP 400, which the url table function never retries.
        instance.query(
            f"CREATE NAMED COLLECTION ai_bad_request AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/bad_request', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint returning an error whose message/type contain control characters, used to assert
        # they are sanitized before landing in the logged exception.
        instance.query(
            f"CREATE NAMED COLLECTION ai_error_control_chars AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/error_control_chars', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoint returning a non-JSON error body with control characters, exercising the
        # raw-body fallback of the error formatter.
        instance.query(
            f"CREATE NAMED COLLECTION ai_error_nonjson AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/error_nonjson', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoints returning a valid HTTP 200 body but a non-completion `finish_reason`, used to test
        # that incomplete generations are rejected (and benign non-"stop" reasons are not).
        instance.query(
            f"CREATE NAMED COLLECTION ai_truncated AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/truncated', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_content_filter AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/content_filter', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_unknown_reason AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/unknown_reason', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_tool_calls AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/tool_calls', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_pause_turn AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/pause_turn', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_refusal AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/refusal', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Anthropic-provider collections, used to test the Anthropic `stop_reason` normalization.
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_stop_sequence AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/stop_sequence', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_max_tokens AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/max_tokens', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_context_window AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/context_window', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_anthropic_tool_use AS "
            f"provider = 'anthropic', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/tool_use', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # `api_key` is optional (some providers, e.g. a local Ollama, need no auth).
        # This collection omits it so we can assert no `Authorization` header is sent.
        instance.query(
            f"CREATE NAMED COLLECTION ai_no_key AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions', "
            f"model = 'test-model'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed_error AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings_error', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed_dup_index AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings_dup_index', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed_wrong_count AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings_wrong_count', "
            f"api_key = 'test-key'"
        )
        # Endpoint that always replies HTTP 429, as a rate-limited provider would.
        instance.query(
            f"CREATE NAMED COLLECTION ai_rate_limited AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/rate_limited', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        # Endpoints that drop the connection for the first N requests (armed via /set-flaky),
        # used to test that transient network failures are retried like the url table function.
        instance.query(
            f"CREATE NAMED COLLECTION ai_flaky AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/flaky', "
            f"model = 'test-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_embed_flaky AS "
            f"provider = 'openai', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/embeddings_flaky', "
            f"api_key = 'test-key'"
        )
        # aiRelevance resolves `model` from the map, falling back to the named collection, so these
        # collections define a default `model`.
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_slow AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_slow', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_error AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_error', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_tokens AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_tokens', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_tokens_dup_index AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_tokens_dup_index', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_drop_last AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_drop_last', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_no_score AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_no_score', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )
        instance.query(
            f"CREATE NAMED COLLECTION ai_rerank_flaky_body AS "
            f"provider = 'cohere', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v2/rerank_flaky_body', "
            f"model = 'test-rerank-model', "
            f"api_key = 'test-key'"
        )

        instance.query("CREATE TABLE test_input (x String) ENGINE = Memory")
        instance.query(
            "CREATE TABLE test_input_nullable (x Nullable(String)) ENGINE = Memory"
        )
        # MergeTree is required for a real PREWHERE (other engines rewrite it to WHERE).
        instance.query(
            "CREATE TABLE test_filter_mt (x String) ENGINE = MergeTree ORDER BY x"
        )
        instance.query(
            "CREATE TABLE test_filter_join_left (id UInt32, x String) ENGINE = Memory"
        )
        instance.query(
            "CREATE TABLE test_filter_join_right (id UInt32, tag String) ENGINE = Memory"
        )
        instance.query(
            "CREATE TABLE test_input_pairs (id UInt8, a Nullable(String), b Nullable(String)) ENGINE = Memory"
        )

        yield cluster
    finally:
        cluster.shutdown()


# ---------------------------------------------------------------------------
# AI metrics
# ---------------------------------------------------------------------------


@pytest.fixture
def metrics_collection(started_cluster):
    collections = []

    def create(provider, mode="cached"):
        name = unique_query_id("ai_metrics")
        instance.query(
            f"CREATE NAMED COLLECTION {name} AS provider = '{provider}', "
            f"endpoint = 'http://localhost:{MOCK_PORT}/v1/metrics/{provider}?mode={mode}', "
            "model = 'test-model'"
        )
        collections.append(name)
        return name

    yield create
    for name in collections:
        instance.query(f"DROP NAMED COLLECTION {name}")


@pytest.mark.parametrize("provider,write_tokens", [("openai", 0), ("anthropic", 30)])
@pytest.mark.parametrize("mode", ["cached", "malformed", "truncated"])
@pytest.mark.parametrize("throw_on_error", [0, 1])
def test_ai_metrics_cache_and_latency(
    metrics_collection, provider, write_tokens, mode, throw_on_error
):
    collection = metrics_collection(provider, mode)
    qid = unique_query_id("cache_metrics")
    query = f"SELECT aiGenerate('hello', map('credentials', '{collection}'))"
    settings = {
        "ai_function_throw_on_error": throw_on_error,
        "ai_function_max_retries": 0,
    }
    throws = mode != "cached" and throw_on_error
    if throws:
        error = instance.query_and_get_error(query, settings=settings, query_id=qid)
        assert (
            "MALFORMED_AI_PROVIDER_RESPONSE"
            if mode == "malformed"
            else "AI_PROVIDER_RESPONSE_TRUNCATED"
        ) in error
    else:
        instance.query(query, settings=settings, query_id=qid)
    events = get_profile_events(
        qid, "ExceptionWhileProcessing" if throws else "QueryFinish"
    )
    assert int(events["api_calls"]) == 1
    # Both providers report 100 total input tokens, using different usage fields.
    assert int(events["input_tokens"]) == 100
    assert int(events["output_tokens"]) == 5
    assert int(events["cache_read_tokens"]) == 60
    assert int(events["cache_write_tokens"]) == write_tokens
    assert int(events["rows_processed"]) == (1 if mode == "cached" else 0)
    assert int(events["request_us"]) >= 20000
    assert int(events["retry_backoff_us"]) == 0


@pytest.mark.parametrize(
    "mode", ["no_usage", "no_details", "null_details", "empty_details"]
)
def test_ai_metrics_optional_cache_usage(metrics_collection, mode):
    collection = metrics_collection("openai", mode)
    qid = unique_query_id("optional_cache_metrics")
    instance.query(
        f"SELECT aiGenerate('hello', map('credentials', '{collection}'))", query_id=qid
    )
    events = get_profile_events(qid)
    assert int(events["input_tokens"]) == (0 if mode == "no_usage" else 100)
    assert int(events["cache_read_tokens"]) == 0
    assert int(events["cache_write_tokens"]) == 0


def test_ai_metrics_anthropic_cache_counts_towards_quota(metrics_collection):
    collection = metrics_collection("anthropic")
    qid = unique_query_id("cached_quota_metrics")
    instance.query(
        f"SELECT aiGenerate(toString(number), map('credentials', '{collection}')) FROM numbers(3)",
        settings={
            "max_threads": 1,
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_max_input_tokens_per_query": 100,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 100
    assert int(events["cache_read_tokens"]) == 60
    assert int(events["cache_write_tokens"]) == 30
    assert int(events["rows_processed"]) == 1
    assert int(events["rows_skipped"]) == 2


@pytest.mark.parametrize(
    "expression,calls,processed",
    [
        ("aiGenerate(x, map('credentials', 'ai_mock'))", 4, 4),
        ("aiEmbed(x, 'test-model', map('credentials', 'ai_embed'))", 2, 3),
        ("aiSimilarity(x, x, 'test-model', map('credentials', 'ai_embed'))", 3, 3),
    ],
)
def test_ai_metrics_rows_and_batches(started_cluster, expression, calls, processed):
    qid = unique_query_id("rows_metrics")
    instance.query(
        f"SELECT {expression} FROM (SELECT arrayJoin(['a', '', NULL, 'b', 'c']) AS x)",
        settings={"max_threads": 1, "ai_function_embedding_max_batch_size": 2},
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["rows_processed"]) == processed
    assert int(events["rows_skipped"]) == 0
    assert int(events["api_calls"]) == calls
    assert int(events["request_us"]) > 0
    assert int(events["retry_backoff_us"]) == 0


@pytest.mark.parametrize(
    "expression",
    [
        "aiGenerate(toString(number), map('credentials', 'ai_mock'))",
        "aiEmbed(toString(number), 'test-model', map('credentials', 'ai_embed'))",
        "aiSimilarity(toString(number), toString(number), 'test-model', map('credentials', 'ai_embed'))",
    ],
)
@pytest.mark.parametrize("rows", [0, 9])
def test_ai_metrics_multiple_blocks(started_cluster, expression, rows):
    qid = unique_query_id("blocks_metrics")
    instance.query(
        f"SELECT {expression} FROM numbers({rows})",
        settings={"max_threads": 1, "max_block_size": 2},
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["rows_processed"]) == rows
    if rows == 0:
        assert int(events["api_calls"]) == 0
        assert int(events["request_us"]) == 0


@pytest.mark.parametrize(
    "expression",
    [
        "aiGenerate('hello', map('credentials', 'ai_error'))",
        "aiEmbed('hello', 'test-model', map('credentials', 'ai_embed_error'))",
        "aiSimilarity('hello', 'world', 'test-model', map('credentials', 'ai_embed_error'))",
    ],
)
@pytest.mark.parametrize("throw_on_error", [0, 1])
def test_ai_metrics_retry_latency(started_cluster, expression, throw_on_error):
    qid = unique_query_id("retry_metrics")
    settings = {
        "ai_function_max_retries": 2,
        "ai_function_retry_initial_delay_ms": 10,
        "ai_function_throw_on_error": throw_on_error,
    }
    if throw_on_error:
        error = instance.query_and_get_error(
            f"SELECT {expression}", settings=settings, query_id=qid
        )
        assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error
    else:
        instance.query(f"SELECT {expression}", settings=settings, query_id=qid)
    events = get_profile_events(
        qid, "ExceptionWhileProcessing" if throw_on_error else "QueryFinish"
    )
    assert int(events["api_calls"]) == 3
    assert int(events["input_tokens"]) == 0
    assert int(events["cache_read_tokens"]) == 0
    assert int(events["request_us"]) > 0
    # Two backoffs: 10 ms and 20 ms.
    assert int(events["retry_backoff_us"]) >= 30000


# ---------------------------------------------------------------------------
# aiGenerate
# ---------------------------------------------------------------------------


def test_generate_content_basic(started_cluster):
    result = instance.query(
        "SELECT aiGenerate('hello world', map('credentials', 'ai_mock'))",
    )
    assert result.strip() == "hello world"


def test_generate_content_multiple_rows(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('row1'), ('row2'), ('row3')")
    result = instance.query(
        "SELECT aiGenerate(x, map('credentials', 'ai_mock')) FROM test_input ORDER BY x",
    )
    assert result.strip().split("\n") == ["row1", "row2", "row3"]


def test_generate_uses_text_default_credentials(started_cluster):
    """End-to-end default-credentials path: with no `credentials` in the call, a real (non-empty)
    request must actually use `ai_function_text_default_credentials`, not just resolve it for the
    zero-row fast path. The mock echoes the input back, so a wiring bug would show up here."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('row1'), ('row2')")
    result = instance.query(
        "SELECT aiGenerate(x) FROM test_input ORDER BY x",
        settings={"ai_function_text_default_credentials": "ai_mock"},
    )
    assert result.strip().split("\n") == ["row1", "row2"]


def test_generate_content_profile_events(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b'), ('c')")
    qid = unique_query_id("gen_content_events")
    instance.query(
        "SELECT aiGenerate(x, map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3
    assert int(events["input_tokens"]) == 30  # 3 * 10
    assert int(events["output_tokens"]) == 15  # 3 * 5
    assert int(events["rows_processed"]) == 3
    assert int(events["rows_skipped"]) == 0


def test_generate_content_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query(
        "INSERT INTO test_input_nullable VALUES (NULL), ('hello'), (NULL)"
    )
    result = instance.query(
        "SELECT aiGenerate(x, map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert lines.count("\\N") == 2
    assert lines.count("hello") == 1


def test_generate_content_error_throw(started_cluster):
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_error'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error


def test_generate_content_error_sanitizes_control_chars(started_cluster):
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_error_control_chars'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error
    # Control characters in the provider's error message/type are replaced with spaces, so the whole
    # message stays on one line (no forged log lines) while the text is still readable.
    assert "[err type]: start mid end BEL done" in error
    # The raw control sequences must not survive.
    assert "start\nmid" not in error
    assert "mid\tend" not in error


def test_generate_content_error_nonjson_sanitized(started_cluster):
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_error_nonjson'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error
    # A non-JSON body falls back to the truncated raw body, sanitized to a single readable line.
    assert "Internal Error: stack trace here" in error
    assert "Error:\nstack" not in error


def test_generate_content_error_graceful(started_cluster):
    result = instance.query(
        "SELECT aiGenerate('hello', map('credentials', 'ai_error'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_generate_truncated_response_throw(started_cluster):
    """A well-formed response with `finish_reason="length"` (model hit max_tokens) must be
    rejected as truncated rather than silently returning the partial content."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_truncated'))",
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error


def test_generate_truncated_response_graceful(started_cluster):
    """With `ai_function_throw_on_error = 0`, a truncated response yields the column default ("")."""
    result = instance.query(
        "SELECT aiGenerate('hello', map('credentials', 'ai_truncated'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_generate_truncated_response_counts_tokens(started_cluster):
    """A truncated response still consumed provider tokens, so it must be recorded before the
    rejection: otherwise a query full of truncated rows sees a zero token count and keeps
    dispatching requests past `ai_function_max_output_tokens_per_query`."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input SELECT 'row_' || toString(number) FROM numbers(3)"
    )
    qid = unique_query_id("gen_truncated_quota")
    # The mock reports 10 input / 5 output tokens per call. The first row is rejected as
    # truncated but exhausts the 5-token output cap, so the remaining two rows are skipped
    # without an API call.
    result = instance.query(
        "SELECT aiGenerate(x, map('credentials', 'ai_truncated')) FROM test_input",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_throw_on_error": 0,
            "ai_function_max_output_tokens_per_query": 5,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    assert result.strip() == ""
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 10
    assert int(events["output_tokens"]) == 5
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 3


def test_generate_truncated_response_records_tokens_when_throwing(started_cluster):
    """Rejecting an incomplete response throws out of `executeImpl`, but the provider already
    charged for the call, so the AI counters must still reach `system.query_log`. Without the RAII
    flush the throwing path reported zero for every counter."""
    qid = unique_query_id("gen_truncated_throw_events")
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_truncated'))",
        query_id=qid,
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error
    # The query threw, so its log row is an exception row rather than QueryFinish.
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 10
    assert int(events["output_tokens"]) == 5


def test_generate_content_filter_response_throw(started_cluster):
    """`finish_reason="content_filter"` means the answer was withheld/filtered; reject as incomplete."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_content_filter'))",
    )
    assert "AI_PROVIDER_RESPONSE_INCOMPLETE" in error


def test_generate_content_filter_response_graceful(started_cluster):
    result = instance.query(
        "SELECT aiGenerate('hello', map('credentials', 'ai_content_filter'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_generate_tool_calls_response_throw(started_cluster):
    """OpenAI's `finish_reason="tool_calls"` means the model wants the caller to run a tool, so the
    HTTP 200 carries no final answer. It must be rejected, not returned as empty output."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_tool_calls'))",
    )
    assert "AI_PROVIDER_RESPONSE_INCOMPLETE" in error
    assert "tool_calls" in error
    # ContentFilter raises the same error code with the same reason string, so pin the arm's wording.
    assert "further caller action" in error


def test_generate_tool_calls_response_graceful(started_cluster):
    result = instance.query(
        "SELECT aiGenerate('hello', map('credentials', 'ai_tool_calls'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_generate_anthropic_pause_turn_throw(started_cluster):
    """Anthropic's `stop_reason="pause_turn"` is a paused multi-turn generation, the same
    "HTTP 200 but not a final answer" case as OpenAI's `tool_calls`."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_anthropic_pause_turn'))",
    )
    assert "AI_PROVIDER_RESPONSE_INCOMPLETE" in error
    assert "pause_turn" in error
    assert "further caller action" in error


def test_generate_refusal_response_throw(started_cluster):
    """A structured-output safety refusal keeps `finish_reason="stop"` and carries the explanation in
    `message.refusal` with a null `content`. Checking `finish_reason` alone would accept it as a
    complete empty answer, so the refusal field must be rejected on its own."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_refusal'))",
    )
    assert "AI_PROVIDER_RESPONSE_INCOMPLETE" in error


def test_generate_refusal_response_graceful(started_cluster):
    result = instance.query(
        "SELECT aiGenerate('hello', map('credentials', 'ai_refusal'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_generate_unknown_finish_reason_accepted(started_cluster):
    """An unrecognized `finish_reason` must be accepted as a complete answer, not misclassified as
    truncation (regression guard against rejecting any non-"stop" value)."""
    result = instance.query(
        "SELECT aiGenerate('hello unknown', map('credentials', 'ai_unknown_reason'))",
    )
    assert result.strip() == "hello unknown"


def test_generate_anthropic_stop_sequence_accepted(started_cluster):
    """Anthropic's `stop_reason="stop_sequence"` is a complete answer and must NOT be rejected as
    truncated (this is the exact case the string-comparison catch-all got wrong)."""
    result = instance.query(
        "SELECT aiGenerate('hello anthropic', map('credentials', 'ai_anthropic_stop_sequence'))",
    )
    assert result.strip() == "hello anthropic"


def test_generate_anthropic_max_tokens_throw(started_cluster):
    """Anthropic's `stop_reason="max_tokens"` is truncation and must be rejected."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_anthropic_max_tokens'))",
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error


def test_generate_anthropic_context_window_hint(started_cluster):
    """`model_context_window_exceeded` is truncation too, but raising max_tokens reserves more output
    space and makes it worse, so the hint must point at reducing the input instead."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_anthropic_context_window'))",
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error
    assert "model_context_window_exceeded" in error
    assert "ran out of context window" in error
    assert "larger context window" in error
    # The diagnosis must not name the output token limit either, since that is the wrong limit here.
    assert "Increase max_tokens" not in error
    assert "output token limit" not in error


def test_generate_anthropic_max_tokens_hint(started_cluster):
    """The output-cap case keeps the max_tokens advice, which is correct only for that case."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_anthropic_max_tokens'))",
    )
    assert "output token limit" in error
    assert "Increase max_tokens" in error
    assert "context window" not in error


def test_classify_anthropic_structured_output(started_cluster):
    """Anthropic structured output is a forced tool call, returned with `stop_reason="tool_use"`.
    That is a completed response and must NOT be rejected as incomplete (regression guard: rejecting
    `tool_use` broke every Anthropic `aiClassify`/`aiExtract` call)."""
    result = instance.query(
        "SELECT aiClassify('I love it', ['positive', 'negative', 'neutral'], "
        "map('credentials', 'ai_anthropic_tool_use'))",
    )
    assert result.strip() == "positive"


def test_generate_anthropic_tool_use_rejected(started_cluster):
    """A plain `aiGenerate` request sends no tools, so an Anthropic-compatible endpoint returning
    `stop_reason="tool_use"` is signalling a tool-call turn, not a final answer, and must be rejected.
    `tool_use` is only a completed answer for the forced structured-output path
    (test_classify_anthropic_structured_output)."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('hello', map('credentials', 'ai_anthropic_tool_use'))",
    )
    assert "AI_PROVIDER_RESPONSE_INCOMPLETE" in error


def last_request():
    return json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://localhost:{MOCK_PORT}/last-request"]
        )
    )


def test_generate_without_api_key(started_cluster):
    """A named collection that omits `api_key` resolves and runs end-to-end, and the
    provider sends no `Authorization` header (rather than an empty/dummy token)."""
    result = instance.query(
        "SELECT aiGenerate('no key here', map('credentials', 'ai_no_key'))",
    )
    assert result.strip() == "no key here"
    assert "authorization" not in last_request()["headers"]


def test_generate_with_api_key_sends_auth_header(started_cluster):
    """A keyed collection forwards the key as a `Bearer` `Authorization` header."""
    result = instance.query(
        "SELECT aiGenerate('with key', map('credentials', 'ai_mock'))",
    )
    assert result.strip() == "with key"
    assert last_request()["headers"].get("authorization") == "Bearer test-key"


@pytest.mark.parametrize(
    "host,setting,field,other_field",
    [
        ("localhost", None, "max_tokens", "max_completion_tokens"),
        ("api.openai.com", None, "max_completion_tokens", "max_tokens"),
        ("api.openai.com", "0", "max_tokens", "max_completion_tokens"),
        ("localhost", "1", "max_completion_tokens", "max_tokens"),
    ],
)
def test_output_token_limit_field(started_cluster, host, setting, field, other_field):
    """`use_max_completion_tokens` selects the field that carries the output limit.
    It defaults to `max_completion_tokens` for `api.openai.com`, otherwise to `max_tokens`.
    `api.openai.com` is mapped to the mock server."""
    if host != "localhost":
        instance.append_hosts(host, "127.0.0.1")
    name = f"ai_token_field_{uuid.uuid4().hex}"
    extra = "" if setting is None else f", use_max_completion_tokens = {setting}"
    instance.query(
        f"CREATE NAMED COLLECTION {name} AS provider = 'openai', "
        f"endpoint = 'http://{host}:{MOCK_PORT}/v1/chat/completions', "
        f"model = 'test-model', api_key = 'test-key', allow_insecure_endpoint = 1{extra}"
    )
    try:
        instance.query(f"SELECT aiGenerate('{name}', map('credentials', '{name}'))")
        body = json.loads(last_request()["body"])
        assert body[field] == 4096
        assert other_field not in body

        instance.query(
            f"SELECT aiGenerate('{name} limit', map('credentials', '{name}', 'max_tokens', '77'))"
        )
        assert json.loads(last_request()["body"])[field] == 77
    finally:
        instance.query(f"DROP NAMED COLLECTION {name}")


def test_anthropic_ignores_use_max_completion_tokens(started_cluster):
    """Anthropic requires `max_tokens`, so `use_max_completion_tokens` has no effect there."""
    name = f"ai_token_field_{uuid.uuid4().hex}"
    instance.query(
        f"CREATE NAMED COLLECTION {name} AS provider = 'anthropic', "
        f"endpoint = 'http://localhost:{MOCK_PORT}/v1/anthropic/stop_sequence', "
        f"model = 'test-model', api_key = 'test-key', use_max_completion_tokens = 1"
    )
    try:
        instance.query(f"SELECT aiGenerate('{name}', map('credentials', '{name}'))")
        body = json.loads(last_request()["body"])
        assert body["max_tokens"] == 4096
        assert "max_completion_tokens" not in body
    finally:
        instance.query(f"DROP NAMED COLLECTION {name}")


@pytest.fixture
def header_collection(started_cluster):
    names = []

    def create(provider, endpoint, headers, api_key=None, model=True):
        name = f"ai_custom_headers_{uuid.uuid4().hex}"
        values = {"provider": provider, "endpoint": endpoint}
        if model:
            values["model"] = "test-model"
        if api_key is not None:
            values["api_key"] = api_key
        for index, (header_name, value) in enumerate(headers):
            prefix = f"headers.entry_{index}"
            values[f"{prefix}.name"] = header_name
            values[f"{prefix}.value"] = value

        def quote(value):
            return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

        assignments = ", ".join(
            f"`{key}` = {quote(value)}" for key, value in values.items()
        )
        instance.query(f"CREATE NAMED COLLECTION {name} AS {assignments}")
        names.append(name)
        return name

    yield create
    for name in names:
        instance.query(f"DROP NAMED COLLECTION {name}")


@pytest.mark.parametrize(
    "provider,path,embedding",
    [
        ("openai", "/v1/chat/header_auth", False),
        ("openai", "/v1/embeddings/header_auth", True),
        ("anthropic", "/v1/anthropic/header_auth", False),
    ],
)
def test_custom_headers_authenticate_gateway(
    header_collection, provider, path, embedding
):
    collection = header_collection(
        provider,
        f"http://localhost:{MOCK_PORT}{path}",
        [("x-api-key", "gateway-test-key"), ("X-Tenant", "tenant-a")],
        model=not embedding,
    )
    if embedding:
        query = f"SELECT length(aiEmbed('headers', 'test-model', map('credentials', '{collection}')))"
    else:
        query = f"SELECT aiGenerate('headers', map('credentials', '{collection}'))"
    assert instance.query(query).strip() == ("4" if embedding else "headers")
    if embedding:
        similarity = instance.query(
            f"SELECT aiSimilarity('headers', 'headers', 'test-model', map('credentials', '{collection}'))"
        )
        assert parse_nullable_float(similarity) == pytest.approx(1.0)
    headers = last_request()["headers"]
    assert headers["x-api-key"] == "gateway-test-key"
    assert headers["x-tenant"] == "tenant-a"
    if provider == "anthropic":
        assert headers["anthropic-version"] == "2023-06-01"
    else:
        assert "authorization" not in headers


@pytest.mark.parametrize(
    "provider,path,embedding,header,prefix,suffix",
    [
        ("openai", "/v1/error_marker", False, "X-Tenant", "", ""),
        ("anthropic", "/v1/raw_error_marker", False, "X-Tenant", "", ""),
        ("openai", "/v1/raw_error_marker", True, None, "", ""),
        ("openai", "/v1/error_marker", False, None, " ", " "),
        ("anthropic", "/v1/raw_error_marker", False, None, "\t", "\t"),
        ("openai", "/v1/error_marker", False, "Authorization", "Bearer ", ""),
        ("openai", "/v1/raw_error_marker", False, "Authorization", "Bearer ", ""),
        ("openai", "/v1/error_marker", False, "Authorization", " Bearer ", ""),
        ("openai", "/v1/raw_error_marker", False, "Authorization", "\tBearer ", ""),
        ("openai", "/v1/error_marker", False, "X-API-Key", " ", " "),
        ("anthropic", "/v1/raw_error_marker", False, "X-API-Key", "\t", "\t"),
    ],
)
def test_provider_error_hides_configured_values(
    header_collection, provider, path, embedding, header, prefix, suffix
):
    secret = "fixture-credential-marker"
    header_value = f"{prefix}{secret}{suffix}"
    collection = header_collection(
        provider,
        f"http://localhost:{MOCK_PORT}{path}",
        [(header, header_value)] if header else [],
        api_key=header_value if header is None else None,
        model=not embedding,
    )
    expression = "aiEmbed('x', 'test-model'," if embedding else "aiGenerate('x',"
    qid = unique_query_id("provider_error")
    error = instance.query_and_get_error(
        f"SELECT {expression} map('credentials', '{collection}'))", query_id=qid
    )
    instance.query("SYSTEM FLUSH LOGS")
    logged = instance.query(
        f"SELECT exception FROM system.query_log WHERE query_id = '{qid}' "
        "AND type = 'ExceptionWhileProcessing'"
    )
    for message in (error, logged):
        assert "HTTP 400" in message
        assert "rejected credential [HIDDEN] at gateway" in message
        assert secret not in message


def test_custom_headers_preserve_bearer_and_follow_alter(header_collection):
    collection = header_collection(
        "openai",
        f"http://localhost:{MOCK_PORT}/v1/chat/completions",
        [("X-Tenant", "before")],
        api_key="test-key",
    )
    model = unique_model()
    query = (
        "SELECT aiGenerate('headers', "
        f"map('credentials', '{collection}', 'model', '{model}', 'temperature', '0'))"
    )
    assert instance.query(query, settings=CACHE_ON).strip() == "headers"
    assert last_request()["headers"]["x-tenant"] == "before"

    cached_query = unique_query_id("cached_custom_headers")
    assert instance.query(query, settings=CACHE_ON, query_id=cached_query).strip() == "headers"
    assert int(get_profile_events(cached_query)["cache_hits"]) == 1
    instance.query(
        f"ALTER NAMED COLLECTION {collection} SET `headers.entry_0.value` = 'after'"
    )
    updated_query = unique_query_id("updated_custom_headers")
    assert instance.query(query, settings=CACHE_ON, query_id=updated_query).strip() == "headers"
    assert int(get_profile_events(updated_query)["cache_hits"]) == 0
    headers = last_request()["headers"]
    assert headers["x-tenant"] == "after"
    assert headers["authorization"] == "Bearer test-key"


def test_custom_authorization_without_api_key(header_collection):
    collection = header_collection(
        "openai",
        f"http://localhost:{MOCK_PORT}/v1/chat/completions",
        [("Authorization", "Basic dGVzdDpwYXNz")],
    )
    assert (
        instance.query(
            f"SELECT aiGenerate('headers', map('credentials', '{collection}'))"
        ).strip()
        == "headers"
    )
    assert last_request()["headers"]["authorization"] == "Basic dGVzdDpwYXNz"


@pytest.mark.parametrize(
    "headers,api_key,expected",
    [
        ([("X-Rejected-AI-Test", "header-secret")], None, "forbidden"),
        ([("Invalid Header", "header-secret")], None, "invalid character"),
        ([("X-Tenant", "header-secret\r\nX-Injected: yes")], None, "invalid character"),
        (
            [("X-Tenant", "header-secret"), ("x-tenant", "other")],
            None,
            "Duplicate AI HTTP header",
        ),
        ([("authorization", "header-secret")], "test-key", "Duplicate AI HTTP header"),
        ([("content-length", "header-secret")], None, "cannot be set manually"),
        ([("Transfer-Encoding", "header-secret")], None, "cannot be set manually"),
    ],
)
def test_custom_header_validation(header_collection, headers, api_key, expected):
    collection = header_collection(
        "openai", f"http://localhost:{MOCK_PORT}/v1/chat/completions", headers, api_key
    )
    error = instance.query_and_get_error(
        f"SELECT aiGenerate('headers', map('credentials', '{collection}'))"
    )
    assert expected in error
    assert "header-secret" not in error


def test_generate_model_override_with_default_credentials(started_cluster):
    """`map('model', ...)` overrides the collection's model on the actual request, even when the
    collection itself is selected via `ai_function_text_default_credentials` rather than the map."""
    instance.query(
        "SELECT aiGenerate('hi', map('model', 'override-model'))",
        settings={"ai_function_text_default_credentials": "ai_mock"},
    )
    assert json.loads(last_request()["body"])["model"] == "override-model"


def test_embed_model_override_with_default_credentials(started_cluster):
    """Same for aiEmbed: the required positional `model` argument sets the embedding model on the
    request, with the collection selected via `ai_function_embedding_default_credentials`."""
    instance.query(
        "SELECT aiEmbed('hi', 'override-embed-model')",
        settings={"ai_function_embedding_default_credentials": "ai_embed"},
    )
    assert json.loads(last_request()["body"])["model"] == "override-embed-model"


def test_generate_empty_model_override_with_default_credentials(started_cluster):
    """An explicitly empty `model` in the params map overrides the collection's model: the resolver
    honors presence, not content, so `map('model', '')` sends an empty model (letting an endpoint
    pick one), even though the collection selected via the default setting defines `test-model`."""
    instance.query(
        "SELECT aiGenerate('hi', map('model', ''))",
        settings={"ai_function_text_default_credentials": "ai_mock"},
    )
    assert json.loads(last_request()["body"])["model"] == ""


# Setting every credential/config key in the params map at once. `ai_mock` carries an api_key,
# `ai_no_key` does not, so the auth header proves which collection was actually contacted.
_ALL_PARAMS_QUERY = (
    "SELECT aiGenerate('hi', map("
    "'credentials', 'ai_mock', 'model', 'map-model', 'max_tokens', '7', "
    "'temperature', '0.9', 'system_prompt', 'be terse'))"
)


def _assert_all_params_applied():
    req = last_request()
    body = json.loads(req["body"])
    # `credentials` picked `ai_mock` (keyed) — proves the map won over any default setting.
    assert req["headers"].get("authorization") == "Bearer test-key"
    assert body["model"] == "map-model"
    assert body["max_tokens"] == 7
    assert abs(body["temperature"] - 0.9) < 1e-4
    assert body["messages"][0]["role"] == "system"
    assert body["messages"][0]["content"] == "be terse"


def test_generate_all_map_params_override_setting(started_cluster):
    """Every param passed in the map overrides a default-credentials setting that points at a
    different collection: `credentials` (proven via the auth header) plus `model` / `max_tokens` /
    `temperature` / `system_prompt` all take effect."""
    instance.query(
        _ALL_PARAMS_QUERY,
        settings={"ai_function_text_default_credentials": "ai_no_key"},
    )
    _assert_all_params_applied()


def test_generate_all_map_params_without_setting(started_cluster):
    """The same map, with no default-credentials setting at all: the map supplies everything,
    including `credentials`, and all keys take effect."""
    instance.query(_ALL_PARAMS_QUERY)
    _assert_all_params_applied()


# ---------------------------------------------------------------------------
# aiClassify
# ---------------------------------------------------------------------------


def test_classify_basic(started_cluster):
    """aiClassify sends a response_format with enum constraint.
    The mock returns the first enum value."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('I love this product!')")
    result = instance.query(
        "SELECT aiClassify(x, ['positive', 'negative', 'neutral'], map('credentials', 'ai_mock')) FROM test_input",
    )
    # Mock returns first enum value; postProcessResponse extracts "category" from JSON
    assert result.strip() == "positive"


def test_classify_multiple_rows(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input VALUES ('great'), ('terrible'), ('okay')"
    )
    result = instance.query(
        "SELECT aiClassify(x, ['positive', 'negative', 'neutral'], map('credentials', 'ai_mock')) FROM test_input",
    )
    lines = result.strip().split("\n")
    # All rows get the first enum value from the mock
    assert all(l == "positive" for l in lines)
    assert len(lines) == 3


def test_classify_profile_events(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    qid = unique_query_id("classify_events")
    instance.query(
        "SELECT aiClassify(x, ['cat_a', 'cat_b'], map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == 2


def test_classify_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), ('text')")
    result = instance.query(
        "SELECT aiClassify(x, ['a', 'b'], map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert len(lines) == 2
    assert "\\N" in lines
    assert "a" in lines


# ---------------------------------------------------------------------------
# aiFilter
# ---------------------------------------------------------------------------


def test_filter_basic(started_cluster):
    """aiFilter constrains the model to a JSON-schema boolean `match` field.
    The mock returns true for ordinary messages."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('The package never arrived')")
    result = instance.query(
        "SELECT aiFilter(x, 'the customer is complaining about shipping', map('credentials', 'ai_mock')) FROM test_input",
    )
    assert result.strip() == "1"


def test_filter_negative(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('does not match anything')")
    result = instance.query(
        "SELECT aiFilter(x, 'angry about shipping', map('credentials', 'ai_mock')) FROM test_input",
    )
    assert result.strip() == "0"


def test_filter_where(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input VALUES ('great product'), ('does not match'), ('also good')"
    )
    result = instance.query(
        "SELECT x FROM test_input WHERE aiFilter(x, 'positive feedback', map('credentials', 'ai_mock')) ORDER BY x",
    )
    lines = result.strip().split("\n")
    assert lines == ["also good", "great product"]


PREWHERE_SETTINGS = {
    "optimize_move_to_prewhere": 1,
    "move_all_conditions_to_prewhere": 1,
    "allow_reorder_prewhere_conditions": 1,
}


def count_filter_calls(prefix, where):
    """Runs `SELECT count()` over 16 rows, half of them with `flag = 1`, and returns the number of
    rows and of AI requests."""
    instance.query(
        "CREATE TABLE IF NOT EXISTS prewhere_ai (flag UInt8, text String) ENGINE = MergeTree ORDER BY tuple()"
    )
    instance.query("TRUNCATE TABLE prewhere_ai")
    instance.query(
        "INSERT INTO prewhere_ai SELECT number % 2, 'row ' || toString(number) FROM numbers(16)"
    )
    qid = unique_query_id(prefix)
    rows = instance.query(
        f"SELECT count() FROM prewhere_ai WHERE {where}",
        query_id=qid,
        settings=PREWHERE_SETTINGS,
    )
    return int(rows), int(get_profile_events(qid)["api_calls"])


def test_filter_prewhere_after_cheap_condition(started_cluster):
    """The AI condition is moved to PREWHERE after `flag = 1`, so only the rows passing it are sent."""
    rows, api_calls = count_filter_calls(
        "filter_prewhere_after_cheap",
        "aiFilter(text, 'matches', map('credentials', 'ai_mock')) AND flag = 1",
    )
    assert rows == 8
    assert api_calls == 8


def test_filter_prewhere_behind_condition_left_in_where(started_cluster):
    """`length(text) = flag` uses every queried column, so it stays in WHERE. The AI condition
    stays there too and is evaluated only for the rows passing it, which are none."""
    rows, api_calls = count_filter_calls(
        "filter_prewhere_behind_where",
        "length(text) = flag AND aiFilter(text, 'matches', map('credentials', 'ai_mock'))",
    )
    assert rows == 0
    assert api_calls == 0


def test_filter_truncated_response_throw(started_cluster):
    """aiFilter shares the FunctionBaseAI rejection path. A provider-signalled incomplete reply
    (here `finish_reason="length"`) is an error under the default `ai_function_throw_on_error=1`,
    aborting the query rather than silently dropping the row on a non-answer."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('some text')")
    error = instance.query_and_get_error(
        "SELECT aiFilter(x, 'is positive', map('credentials', 'ai_truncated')) FROM test_input",
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error


def test_filter_truncated_response_graceful(started_cluster):
    """With `ai_function_throw_on_error=0`, a truncated reply maps to `0` and the row is filtered
    out, preserving aiFilter's fail-closed contract."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('some text')")
    result = instance.query(
        "SELECT x FROM test_input WHERE aiFilter(x, 'is positive', map('credentials', 'ai_truncated'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_filter_response_format(started_cluster):
    """aiFilter sends a JSON-schema response_format constraining the model to a boolean `match` field."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('hello')")
    instance.query(
        "SELECT aiFilter(x, 'is a greeting', map('credentials', 'ai_mock')) FROM test_input",
    )
    last = json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://localhost:{MOCK_PORT}/last-request"]
        )
    )
    body = json.loads(last["body"])
    assert body["response_format"]["type"] == "json_schema"
    schema = body["response_format"]["json_schema"]["schema"]
    assert schema["properties"]["match"]["type"] == "boolean"
    assert schema["required"] == ["match"]
    system = next(m["content"] for m in body["messages"] if m["role"] == "system")
    assert "boolean text filter" in system.lower()


def test_filter_no_structured_output(started_cluster):
    """aiFilter still sends `response_format`, but a provider that ignores it and replies with plain
    text must still be handled correctly by the fallback in `FunctionAiFilter::postProcessResponse`:
    a bare `true` matches, `false` doesn't, and an unrecognized reply (neither) fails closed to no
    match rather than matching."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input VALUES ('great product'), ('does not match'), ('gibberish reply')"
    )
    result = instance.query(
        "SELECT x, aiFilter(x, 'positive feedback', map('credentials', 'ai_mock_no_structured_output')) "
        "FROM test_input ORDER BY x",
    )
    lines = result.strip().split("\n")
    assert lines == [
        "does not match\t0",
        "gibberish reply\t0",
        "great product\t1",
    ]

    last = json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://localhost:{MOCK_PORT}/last-request"]
        )
    )
    body = json.loads(last["body"])
    assert body["response_format"]["type"] == "json_schema"


def test_filter_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), ('text')")
    result = instance.query(
        "SELECT aiFilter(x, 'mentions a bug', map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert len(lines) == 2
    assert "\\N" in lines
    assert "1" in lines


def test_filter_profile_events(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    qid = unique_query_id("filter_events")
    instance.query(
        "SELECT aiFilter(x, 'is alphabetic', map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == 2


def test_filter_prewhere(started_cluster):
    """aiFilter is usable in PREWHERE on MergeTree (same filtering as WHERE)."""
    instance.query("TRUNCATE TABLE test_filter_mt")
    instance.query(
        "INSERT INTO test_filter_mt VALUES ('great product'), ('does not match'), ('also good')"
    )
    qid = unique_query_id("filter_prewhere")
    result = instance.query(
        "SELECT x FROM test_filter_mt "
        "PREWHERE aiFilter(x, 'positive feedback', map('credentials', 'ai_mock')) "
        "ORDER BY x",
        query_id=qid,
    )
    assert result.strip().split("\n") == ["also good", "great product"]
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 3


def test_filter_join_on(started_cluster):
    """aiFilter in JOIN ... ON with a left-only predicate: one LLM call per left row.

    When the filter does not depend on the right table, ClickHouse can evaluate it once
    per left row (not once per candidate pair), which is the cheap/correct pattern.
    """
    instance.query("TRUNCATE TABLE test_filter_join_left")
    instance.query("TRUNCATE TABLE test_filter_join_right")
    instance.query(
        "INSERT INTO test_filter_join_left VALUES "
        "(1, 'great product'), (2, 'does not match'), (3, 'also good')"
    )
    instance.query(
        "INSERT INTO test_filter_join_right VALUES "
        "(1, 'a'), (1, 'b'), (2, 'c'), (3, 'd')"
    )
    qid = unique_query_id("filter_join_on")
    result = instance.query(
        """
        SELECT l.x, r.tag
        FROM test_filter_join_left AS l
        INNER JOIN test_filter_join_right AS r
            ON aiFilter(l.x, 'positive feedback', map('credentials', 'ai_mock'))
            AND l.id = r.id
        ORDER BY l.x, r.tag
        """,
        query_id=qid,
    )
    assert result.strip().split("\n") == [
        "also good\td",
        "great product\ta",
        "great product\tb",
    ]
    events = get_profile_events(qid)
    # Three left rows, one API call each — not one call per (left,right) candidate pair.
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 3


def test_filter_join_on_per_pair(started_cluster):
    """aiFilter in JOIN ... ON that depends on both sides is evaluated per candidate pair."""
    instance.query("TRUNCATE TABLE test_filter_join_left")
    instance.query("TRUNCATE TABLE test_filter_join_right")
    instance.query(
        "INSERT INTO test_filter_join_left VALUES (1, 'great product'), (2, 'also good')"
    )
    instance.query(
        "INSERT INTO test_filter_join_right VALUES (1, 'ok'), (1, 'does not match')"
    )
    qid = unique_query_id("filter_join_on_pair")
    result = instance.query(
        """
        SELECT l.x, r.tag
        FROM test_filter_join_left AS l
        INNER JOIN test_filter_join_right AS r
            ON l.id = r.id
            AND aiFilter(
                concat(l.x, ' ', r.tag),
                'positive feedback',
                map('credentials', 'ai_mock')
            )
        ORDER BY l.x, r.tag
        """,
        query_id=qid,
    )
    # Mock returns false when the user message contains "does not match".
    assert result.strip().split("\n") == ["great product\tok"]
    events = get_profile_events(qid)
    # Two right matches for id=1 → two candidate pairs (and one LLM call each).
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == 2


# ---------------------------------------------------------------------------
# aiExtract — simple instruction mode
# ---------------------------------------------------------------------------


def test_extract_simple_instruction(started_cluster):
    """With a plain text instruction, aiExtract uses a response_format with a
    single 'result' field. postProcessResponse extracts the value."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('The price is $42.99')")
    result = instance.query(
        "SELECT aiExtract(x, 'the price', map('credentials', 'ai_mock')) FROM test_input",
    )
    # Mock returns {"result": "<user_message>"}, postProcess extracts the value
    assert result.strip() == "The price is $42.99"


def test_extract_json_schema(started_cluster):
    """With a JSON schema instruction, aiExtract builds a multi-field response_format.
    The mock populates each field with the user message."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('John is 30 years old')")
    result = instance.query(
        """SELECT aiExtract(x, '{"name": "person name", "age": "person age"}', map('credentials', 'ai_mock')) FROM test_input""",
    )
    # Mock returns {"name": "<user_msg>", "age": "<user_msg>"}
    # postProcessResponse returns raw JSON since there's no single "result" field
    parsed = json.loads(result.strip())
    assert "name" in parsed
    assert "age" in parsed


def test_extract_json_schema_sole_result_field(started_cluster):
    """A schema whose only field is `result` returns the JSON object, also for a `null` value.
    Only instruction mode unwraps `result`."""
    schema = """'{"result": "the value"}'"""
    assert (
        instance.query(f"SELECT aiExtract('sample', {schema}, map('credentials', 'ai_mock'))")
        == '{"result": "sample"}\n'
    )
    assert (
        instance.query(f"SELECT aiExtract('sample', {schema}, map('credentials', 'ai_mock_null_fields'))")
        == '{"result": null}\n'
    )
    # Instruction mode keeps returning an empty string for `null`.
    assert (
        instance.query("SELECT aiExtract('sample', 'the value', map('credentials', 'ai_mock_null_fields'))")
        == "\n"
    )


def test_extract_multiple_rows(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('text1'), ('text2'), ('text3')")
    qid = unique_query_id("extract_events")
    instance.query(
        "SELECT aiExtract(x, 'main topic', map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 3


def test_extract_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), ('some text')")
    result = instance.query(
        "SELECT aiExtract(x, 'key info', map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert "\\N" in lines
    assert len(lines) == 2


def test_structured_output_leading_whitespace(started_cluster):
    """A structured reply that starts with whitespace is still unwrapped by
    aiClassify, aiFilter and aiExtract."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('The checkout page crashes')")
    result = instance.query(
        "SELECT aiClassify(x, ['bug', 'question'], map('credentials', 'ai_mock_leading_whitespace')), "
        "aiFilter(x, 'is a bug report', map('credentials', 'ai_mock_leading_whitespace')), "
        "aiExtract(x, 'the page', map('credentials', 'ai_mock_leading_whitespace')) FROM test_input",
    )
    assert result.strip() == "bug\t1\tThe checkout page crashes"


def test_no_structured_output_strips_whitespace(started_cluster):
    """A bare-text reply from a provider that ignores `response_format` is trimmed too."""
    result = instance.query(
        "SELECT hex(aiClassify('\\n\\nbug', ['bug', 'question'], map('credentials', 'ai_mock_no_structured_output'))), "
        "hex(aiClassify(' {bug} ', [' {bug} '], map('credentials', 'ai_mock_no_structured_output'))), "
        "hex(aiExtract('  the page\\n', 'the page', map('credentials', 'ai_mock_no_structured_output')))",
    )
    assert result == "627567\t7B6275677D\t7468652070616765\n"


# ---------------------------------------------------------------------------
# aiTranslate
# ---------------------------------------------------------------------------


def test_translate_basic(started_cluster):
    """aiTranslate has no response_format — plain text echo from mock."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('Hello world')")
    result = instance.query(
        "SELECT aiTranslate(x, 'French', map('credentials', 'ai_mock')) FROM test_input",
    )
    assert result.strip() == "Hello world"


def test_translate_multiple_rows(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('one'), ('two'), ('three')")
    result = instance.query(
        "SELECT aiTranslate(x, 'Spanish', map('credentials', 'ai_mock')) FROM test_input ORDER BY x",
    )
    assert result.strip().split("\n") == ["one", "three", "two"]


def test_translate_with_instructions(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('Hello')")
    result = instance.query(
        "SELECT aiTranslate(x, 'German', map('credentials', 'ai_mock', 'instructions', 'Use formal tone')) FROM test_input",
    )
    assert result.strip() == "Hello"

    last = json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://localhost:{MOCK_PORT}/last-request"]
        )
    )
    assert last["path"] == "/v1/chat/completions"
    sent = last["body"]
    assert "German" in sent
    assert "Use formal tone" in sent


def test_translate_profile_events(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    qid = unique_query_id("translate_events")
    instance.query(
        "SELECT aiTranslate(x, 'Japanese', map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == 2


def test_translate_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), ('hello')")
    result = instance.query(
        "SELECT aiTranslate(x, 'French', map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert "\\N" in lines
    assert "hello" in lines


# ---------------------------------------------------------------------------
# aiRedact
# ---------------------------------------------------------------------------


def test_redact_basic(started_cluster):
    """aiRedact returns the model's text directly. The mock echoes the user message back."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input VALUES ('customer John Doe, john@doe.org')"
    )
    result = instance.query(
        "SELECT aiRedact(x, ['email', 'name'], map('credentials', 'ai_mock')) FROM test_input",
    )
    assert result.strip() == "customer John Doe, john@doe.org"
    # The category list is forwarded to the provider in the system prompt.
    sent = last_request()["body"]
    assert "email" in sent and "name" in sent


def test_redact_default_categories_empty_array(started_cluster):
    """An empty categories array is accepted and falls back to the default set of PII categories."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('some text with pii')")
    result = instance.query(
        "SELECT aiRedact(x, [], map('credentials', 'ai_mock')) FROM test_input",
    )
    assert result.strip() == "some text with pii"
    # The mock just echoes the input, so check the documented default category set is what
    # actually reaches the provider.
    system_prompt = json.loads(last_request()["body"])["messages"][0]["content"]
    for category in ("NAME", "EMAIL", "PHONE_NUMBER", "ADDRESS", "CREDIT_CARD", "IP_ADDRESS"):
        assert category in system_prompt, f"default category {category} missing from prompt"


def test_redact_replacement_forwarded(started_cluster):
    """The `replacement` token is embedded in the system prompt sent to the provider."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('redact me')")
    instance.query(
        "SELECT aiRedact(x, ['email'], map('credentials', 'ai_mock', 'replacement', '<<HIDDEN>>')) FROM test_input",
    )
    body = json.loads(last_request()["body"])
    assert body["messages"][0]["role"] == "system"
    assert "<<HIDDEN>>" in body["messages"][0]["content"]


def test_redact_multiple_rows(started_cluster):
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b'), ('c')")
    qid = unique_query_id("redact_events")
    instance.query(
        "SELECT aiRedact(x, ['email'], map('credentials', 'ai_mock')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 3


def test_redact_null_input(started_cluster):
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), ('text')")
    result = instance.query(
        "SELECT aiRedact(x, ['email'], map('credentials', 'ai_mock')) FROM test_input_nullable",
    )
    lines = result.strip().split("\n")
    assert len(lines) == 2
    assert "\\N" in lines
    assert "text" in lines


def test_redact_error_graceful(started_cluster):
    """With ai_function_throw_on_error = 0, a provider error yields an empty string."""
    result = instance.query(
        "SELECT aiRedact('customer John Doe, john@doe.org', ['email', 'name'], map('credentials', 'ai_error'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


def test_redact_error_throw(started_cluster):
    """By default (`ai_function_throw_on_error = 1`) a provider error propagates."""
    error = instance.query_and_get_error(
        "SELECT aiRedact('secret', ['email'], map('credentials', 'ai_error'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error


def test_redact_truncated_response_throw(started_cluster):
    """A truncated redaction reply (`finish_reason="length"`) must be rejected, not returned as
    partially redacted text: for a PII-redaction function, silently returning a truncated answer
    would leak unredacted content."""
    error = instance.query_and_get_error(
        "SELECT aiRedact('customer John Doe, john@doe.org', ['email', 'name'], map('credentials', 'ai_truncated'))",
    )
    assert "AI_PROVIDER_RESPONSE_TRUNCATED" in error


def test_redact_truncated_response_graceful(started_cluster):
    """With `ai_function_throw_on_error = 0`, a truncated redaction reply yields the column default
    ("") instead of partially redacted text."""
    result = instance.query(
        "SELECT aiRedact('customer John Doe, john@doe.org', ['email', 'name'], map('credentials', 'ai_truncated'))",
        settings={"ai_function_throw_on_error": 0},
    )
    assert result.strip() == ""


# ---------------------------------------------------------------------------
# aiEmbed
# ---------------------------------------------------------------------------


def parse_embedding(s):
    """Parse a TabSeparated `Array(Float32)` cell like '[0.1,0.2,0.3]' into a list."""
    s = s.strip()
    if not s or s == "[]":
        return []
    return [float(v) for v in s.strip("[]").split(",")]


def test_embed_basic(started_cluster):
    """Single-row aiEmbed returns an `Array(Float32)` of the model's native size."""
    result = instance.query(
        "SELECT aiEmbed('hello', 'test-embed-model', map('credentials', 'ai_embed'))",
    )
    vec = parse_embedding(result)
    assert len(vec) == 4  # DEFAULT_EMBED_DIM in mock server
    assert any(v != 0.0 for v in vec)


def test_embed_rejects_model_in_named_collection(started_cluster):
    """aiEmbed takes `model` as a positional argument and never reads it from the named collection.
    A collection that defines `model` (e.g. the text collection `ai_mock`) is rejected rather than
    silently ignored."""
    error = instance.query_and_get_error(
        "SELECT aiEmbed('hello', 'test-embed-model', map('credentials', 'ai_mock'))",
    )
    assert "BAD_ARGUMENTS" in error
    assert "defines 'model'" in error


def test_embed_uses_embedding_default_credentials(started_cluster):
    """End-to-end default-credentials path for embeddings: with no `credentials` in the call, a real
    (non-empty) request must actually use `ai_function_embedding_default_credentials`. Confirms the
    embedding default is applied on the request path, not only for the zero-row fast path."""
    result = instance.query(
        "SELECT aiEmbed('hello', 'test-embed-model')",
        settings={"ai_function_embedding_default_credentials": "ai_embed"},
    )
    vec = parse_embedding(result)
    assert len(vec) == 4  # DEFAULT_EMBED_DIM in mock server
    assert any(v != 0.0 for v in vec)


def test_embed_multiple_rows(started_cluster):
    """Multiple rows go through one batched request; each row gets its own vector."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('alpha'), ('beta'), ('gamma')")
    result = instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input ORDER BY x",
    )
    rows = [parse_embedding(line) for line in result.strip().split("\n")]
    assert len(rows) == 3
    assert all(len(v) == 4 for v in rows)
    # Different inputs should yield different vectors (mock uses input bytes).
    assert len({tuple(v) for v in rows}) == 3


def test_embed_with_dimensions(started_cluster):
    """The `dimensions` argument is forwarded to the provider and honored in the response."""
    result = instance.query(
        "SELECT aiEmbed('hello world', 'test-embed-model', map('credentials', 'ai_embed', 'dimensions', '16'))",
    )
    vec = parse_embedding(result)
    assert len(vec) == 16


def test_embed_null_and_empty_input(started_cluster):
    """`NULL` and empty-string inputs map to `[]` without making an API call."""
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query(
        "INSERT INTO test_input_nullable VALUES (NULL), (''), ('hi')"
    )
    qid = unique_query_id("embed_null_empty")
    result = instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input_nullable ORDER BY x NULLS FIRST",
        query_id=qid,
    )
    rows = [parse_embedding(line) for line in result.strip().split("\n")]
    assert len(rows) == 3
    empties = sum(1 for v in rows if v == [])
    non_empties = sum(1 for v in rows if v)
    assert empties == 2
    assert non_empties == 1

    events = get_profile_events(qid)
    # Only the single non-empty row triggers an API call; NULL/'' are pre-filtered
    # and contribute to neither `rows_processed` nor `rows_skipped` (the latter is
    # reserved for rows that received a default value due to quota or error).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 1
    assert int(events["rows_skipped"]) == 0


def test_embed_profile_events_token_accounting(started_cluster):
    """`AIInputTokens` accumulates across rows. Mock reports `prompt_tokens = sum(len(inputs))`."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('abc'), ('de'), ('fghi')")
    qid = unique_query_id("embed_tokens")
    instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        query_id=qid,
    )
    events = get_profile_events(qid)
    # All three rows fit in one batched call (default batch size is 100).
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 3 + 2 + 4
    assert int(events["rows_processed"]) == 3
    assert int(events["rows_skipped"]) == 0


def test_embed_batching(started_cluster):
    """`ai_function_embedding_max_batch_size` splits inputs across HTTP calls."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input SELECT 'row_' || toString(number) FROM numbers(5)"
    )
    qid = unique_query_id("embed_batch")
    instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        settings={"ai_function_embedding_max_batch_size": 2},
        query_id=qid,
    )
    events = get_profile_events(qid)
    # 5 rows / batch of 2 -> ceil(5/2) = 3 HTTP calls.
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 5
    assert int(events["rows_skipped"]) == 0


def test_embed_error_throw(started_cluster):
    """By default, provider errors propagate as `RECEIVED_ERROR_FROM_REMOTE_IO_SERVER`."""
    error = instance.query_and_get_error(
        "SELECT aiEmbed('hello', 'test-embed-model', map('credentials', 'ai_embed_error'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error


def test_embed_quota_throw_records_input_tokens(started_cluster):
    """With `ai_function_throw_on_quota_exceeded = 1` the second batch throws from `checkQuotas`, so
    the tokens the first batch really consumed must still be reported. Pins `AIInputTokens`, which the
    failed-request tests cannot: there the very first call fails, leaving nothing to count."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input SELECT 'row_' || toString(number) FROM numbers(4)"
    )
    qid = unique_query_id("embed_quota_throw")
    # Batch size 1 and rows of length 5 ("row_0".."row_3"): the first batch consumes the whole
    # 5-token cap, so the second trips the quota and raises instead of skipping.
    error = instance.query_and_get_error(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_embedding_max_batch_size": 1,
            "ai_function_max_input_tokens_per_query": 5,
            "ai_function_throw_on_quota_exceeded": 1,
        },
        query_id=qid,
    )
    assert "LIMIT_EXCEEDED" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 5  # "row_0"


def test_embed_quota_throw_records_rows_processed(started_cluster):
    """Same throw, seen through the row counters: `aiEmbed` embeds one text per row, so the rows the
    first batch did embed must survive `embedTexts` throwing on the second."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input SELECT 'row_' || toString(number) FROM numbers(4)"
    )
    qid = unique_query_id("embed_quota_throw_rows")
    error = instance.query_and_get_error(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_embedding_max_batch_size": 1,
            "ai_function_max_input_tokens_per_query": 5,
            "ai_function_throw_on_quota_exceeded": 1,
        },
        query_id=qid,
    )
    assert "LIMIT_EXCEEDED" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["rows_processed"]) == 1  # "row_0" was embedded before the quota tripped
    assert int(events["rows_skipped"]) == 0  # the quota raised instead of skipping


def test_embed_malformed_response_records_input_tokens(started_cluster):
    """A `200` body the provider billed for but that fails validation still consumed tokens, so they must
    reach `system.query_log` and `AIQuotaTracker` rather than being lost with the rejected payload."""
    qid = unique_query_id("embed_malformed_tokens")
    error = instance.query_and_get_error(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed_dup_index')) FROM (SELECT arrayJoin(['a', 'b']) AS x)",
        settings={"ai_function_max_retries": 0},
        query_id=qid,
    )
    assert "MALFORMED_AI_PROVIDER_RESPONSE" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 2  # the mock bills one token per input character: "a", "b"


def test_generate_malformed_response_records_input_tokens(started_cluster):
    """Same guarantee on the text path: a chat `200` the provider billed for still reports its tokens when
    the body fails validation. Uses `ai_function_throw_on_error = 0` so the query reaches `QueryFinish`."""
    qid = unique_query_id("generate_malformed_tokens")
    result = instance.query(
        "SELECT aiGenerate('hi', map('credentials', 'ai_no_choices'))",
        settings={
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 0,
        },
        query_id=qid,
    )
    assert result.strip() == ""  # the rejected response yields no output
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 7  # `usage.prompt_tokens` of the rejected body


def test_generate_malformed_response_counts_tokens_against_quota(started_cluster):
    """The tokens of a billed-but-rejected response must reach `AIQuotaTracker`, not only `system.query_log`:
    the first row spends the whole input-token cap, so the second row is never dispatched."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    qid = unique_query_id("generate_malformed_quota")
    instance.query(
        "SELECT aiGenerate(x, map('credentials', 'ai_no_choices')) FROM test_input",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_throw_on_error": 0,
            "ai_function_throw_on_quota_exceeded": 0,
            "ai_function_max_retries": 0,
            "ai_function_max_input_tokens_per_query": 7,
        },
        query_id=qid,
    )
    events = get_profile_events(qid)
    # One request only: the first response's 7 rejected-but-billed tokens met the cap.
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 7
    assert int(events["rows_skipped"]) == 2  # one rejected response, one row never dispatched


def test_anthropic_malformed_response_records_input_tokens(started_cluster):
    """Same guarantee through `AnthropicProvider`, whose body shape and usage keys differ from OpenAI's."""
    qid = unique_query_id("anthropic_malformed_tokens")
    result = instance.query(
        "SELECT aiGenerate('hi', map('credentials', 'ai_anthropic_no_content'))",
        settings={
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 0,
        },
        query_id=qid,
    )
    assert result.strip() == ""  # the rejected response yields no output
    assert int(get_profile_events(qid)["input_tokens"]) == 9  # `usage.input_tokens` of the rejected body


def test_similarity_row_counters_stay_zero_on_throw(started_cluster):
    """`aiSimilarity` scores rows only once every batch is embedded, so a throw mid-embedding leaves no
    scored row to report even though the first row's pair was embedded and billed. Pins that split: the
    embedding counters are reported, the row counters are zero because no row was scored."""
    qid = unique_query_id("sim_throw_rows")
    # Batch size 2 over rows ('a','b') and ('c','d'): the first batch embeds row 0's pair and consumes the
    # 2-token cap, so the second batch raises instead of embedding row 1.
    error = instance.query_and_get_error(
        "SELECT aiSimilarity(p.1, p.2, 'test-embed-model', map('credentials', 'ai_embed')) "
        "FROM (SELECT arrayJoin([('a', 'b'), ('c', 'd')]) AS p)",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_embedding_max_batch_size": 2,
            "ai_function_max_input_tokens_per_query": 2,
            "ai_function_throw_on_quota_exceeded": 1,
        },
        query_id=qid,
    )
    assert "LIMIT_EXCEEDED" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 2  # "a" and "b" were embedded and billed
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 0


def test_embed_error_throw_records_api_calls(started_cluster):
    """The provider was called and charged for it, so `embedTexts` must report the usage counters even
    though it rethrows. They used to be lost with the `EmbeddingResult` that never reached the caller."""
    qid = unique_query_id("embed_error_throw_events")
    error = instance.query_and_get_error(
        "SELECT aiEmbed('hello', 'test-embed-model', map('credentials', 'ai_embed_error'))",
        settings={"ai_function_max_retries": 0},
        query_id=qid,
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error
    # The query threw, so its log row is an exception row rather than QueryFinish.
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1  # one attempt, retries disabled


def test_similarity_error_throw_records_api_calls(started_cluster):
    """Same guarantee through the other `embedTexts` caller, which counts rows differently."""
    qid = unique_query_id("similarity_error_throw_events")
    instance.query_and_get_error(
        "SELECT aiSimilarity('a', 'b', 'test-embed-model', map('credentials', 'ai_embed_error'))",
        settings={"ai_function_max_retries": 0},
        query_id=qid,
    )
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1


def test_embed_error_graceful(started_cluster):
    """With `ai_function_throw_on_error = 0` the failed batch's rows become `[]`."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    result = instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed_error')) FROM test_input",
        settings={
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 0,
        },
    )
    rows = [parse_embedding(line) for line in result.strip().split("\n")]
    assert rows == [[], []]


def test_embed_duplicate_index_rejected(started_cluster):
    """`OpenAIProvider::embed` rejects responses with duplicate `index` values."""
    error = instance.query_and_get_error(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed_dup_index')) FROM (SELECT arrayJoin(['a', 'b']) AS x)",
        settings={"ai_function_max_retries": 0},
    )
    assert "MALFORMED_AI_PROVIDER_RESPONSE" in error
    assert "duplicates" in error or "duplicate" in error.lower()


def test_embed_wrong_count_rejected(started_cluster):
    """`OpenAIProvider::embed` rejects responses whose `data` size != number of inputs."""
    error = instance.query_and_get_error(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed_wrong_count')) FROM (SELECT arrayJoin(['a', 'b']) AS x)",
        settings={"ai_function_max_retries": 0},
    )
    assert "MALFORMED_AI_PROVIDER_RESPONSE" in error


def test_embed_empty_input_table(started_cluster):
    """Zero-row input must not make any API calls."""
    instance.query("TRUNCATE TABLE test_input")
    qid = unique_query_id("embed_zero_rows")
    result = instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        query_id=qid,
    )
    assert result.strip() == ""
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 0
    assert int(events["rows_processed"]) == 0


def test_embed_quota_input_tokens_exceeded(started_cluster):
    """When the input-token quota is exceeded, remaining batches are skipped."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query(
        "INSERT INTO test_input SELECT 'row_' || toString(number) FROM numbers(4)"
    )
    qid = unique_query_id("embed_quota")
    # Each batch costs `sum(len(text))` input tokens. With batch_size=1 and rows
    # of length 5 ("row_0".."row_3"), the second batch pushes us over a 5-token cap.
    result = instance.query(
        "SELECT aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        settings={
            # One request at a time, so the token quota is seen before the next request.
            "ai_function_max_concurrent_requests_per_thread": 1,
            "ai_function_embedding_max_batch_size": 1,
            "ai_function_max_input_tokens_per_query": 5,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    rows = [parse_embedding(line) for line in result.strip().split("\n")]
    # First batch succeeds, remaining batches are aborted and produce [].
    assert sum(1 for r in rows if r) == 1
    assert sum(1 for r in rows if not r) == 3
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    # Quota-aborted live rows count as `rows_skipped` — they received a default
    # value due to a quota cut, matching the documented `AIRowsSkipped` semantics.
    assert int(events["rows_processed"]) == 1
    assert int(events["rows_skipped"]) == 3


# ---------------------------------------------------------------------------
# Retry on transient network errors (like the url table function)
# ---------------------------------------------------------------------------


def set_flaky(count):
    """Arm the mock's flaky endpoints to fail their next `count` requests with a dropped
    connection (a transient network error). `count=0` disarms them."""
    instance.exec_in_container(
        ["curl", "-s", f"http://localhost:{MOCK_PORT}/set-flaky?count={count}"]
    )


def test_generate_retries_on_network_error(started_cluster):
    """A transient network failure (connection dropped without a response) is retried, matching
    the url table function. With enough retries the call recovers and ultimately succeeds."""
    set_flaky(2)
    qid = unique_query_id("gen_retry_net")
    result = instance.query(
        "SELECT aiGenerate('recover me', map('credentials', 'ai_flaky'))",
        settings={
            "ai_function_max_retries": 5,
        },
        query_id=qid,
    )
    assert result.strip() == "recover me"
    events = get_profile_events(qid)
    # 2 failed attempts + 1 successful attempt for the single row.
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 1


def _request_outcome_events(query_id):
    instance.query("SYSTEM FLUSH LOGS")
    return [
        int(v)
        for v in instance.query(
            f"SELECT ProfileEvents['AIAPICallsRetried'], ProfileEvents['AIAPICallsFailed'], "
            f"ProfileEvents['AIAPICallsThrottled'] FROM system.query_log "
            f"WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
        ).split()
    ]


def _server_event(name):
    return int(instance.query(f"SELECT sum(value) FROM system.events WHERE event = '{name}'").strip() or 0)


def test_request_outcome_profile_events(started_cluster):
    """`AIAPICallsRetried`, `AIAPICallsFailed` and `AIAPICallsThrottled` count request outcomes per query
    and for the whole server, including failures swallowed by `ai_function_throw_on_error = 0`."""
    settings = {"ai_function_throw_on_error": 0, "ai_function_retry_initial_delay_ms": 1}

    # Two dropped connections, then success: two retries, no failure.
    set_flaky(2)
    qid = unique_query_id("outcome_recovered")
    instance.query(
        "SELECT aiGenerate('x', map('credentials', 'ai_flaky')) FORMAT Null",
        settings={**settings, "ai_function_max_retries": 5},
        query_id=qid,
    )
    assert _request_outcome_events(qid) == [2, 0, 0]

    # Every attempt dropped: one retry, then the request fails and the row gets a default value.
    set_flaky(10)
    try:
        qid = unique_query_id("outcome_failed")
        instance.query(
            "SELECT aiGenerate('x', map('credentials', 'ai_flaky')) FORMAT Null",
            settings={**settings, "ai_function_max_retries": 1},
            query_id=qid,
        )
    finally:
        set_flaky(0)
    assert _request_outcome_events(qid) == [1, 1, 0]

    # HTTP 429 on both attempts: both are throttled, one is retried, the request fails.
    throttled_before = _server_event("AIAPICallsThrottled")
    qid = unique_query_id("outcome_throttled")
    instance.query(
        "SELECT aiGenerate('x', map('credentials', 'ai_rate_limited')) FORMAT Null",
        settings={**settings, "ai_function_max_retries": 1},
        query_id=qid,
    )
    assert _request_outcome_events(qid) == [1, 1, 2]
    assert _server_event("AIAPICallsThrottled") - throttled_before == 2


def test_generate_network_error_not_retried_when_disabled(started_cluster):
    """With `ai_function_max_retries = 0`, a network failure is surfaced rather than retried."""
    set_flaky(10)
    try:
        error = instance.query_and_get_error(
            "SELECT aiGenerate('no retry', map('credentials', 'ai_flaky'))",
            settings={
                "ai_function_max_retries": 0,
            },
        )
        assert error  # a network/IO error is raised instead of a result
    finally:
        set_flaky(0)


def test_embed_retries_on_network_error(started_cluster):
    """The embedding path retries transient network failures too."""
    set_flaky(2)
    qid = unique_query_id("embed_retry_net")
    result = instance.query(
        "SELECT aiEmbed('hello', 'test-embed-model', map('credentials', 'ai_embed_flaky'))",
        settings={
            "ai_function_max_retries": 5,
        },
        query_id=qid,
    )
    vec = parse_embedding(result)
    assert len(vec) == 4  # DEFAULT_EMBED_DIM in mock server
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3
    assert int(events["rows_processed"]) == 1


# ---------------------------------------------------------------------------
# Provider HTTP-status retry policy (matches the url table function):
# deterministic client errors (400/401/403/404/405/501) are surfaced immediately,
# transient/server-side errors (5xx, …) are retried.
# ---------------------------------------------------------------------------


def test_generate_deterministic_http_error_not_retried(started_cluster):
    """A deterministic provider HTTP status (400 Bad Request) is surfaced immediately and is NOT
    retried, even with `ai_function_max_retries` enabled — exactly like the url table function,
    which never retries 400/401/403/404/405/501. Only a single API call is made."""
    qid = unique_query_id("gen_400_no_retry")
    result = instance.query(
        "SELECT aiGenerate('bad request', map('credentials', 'ai_bad_request'))",
        settings={
            "ai_function_max_retries": 5,
            "ai_function_throw_on_error": 0,
        },
        query_id=qid,
    )
    # Non-retriable error with throw_on_error = 0: the row is skipped, producing an empty result.
    assert result.strip() == ""
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1  # exactly one call: the 400 was not retried
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 1


def test_generate_deterministic_http_error_throws(started_cluster):
    """With the default `ai_function_throw_on_error = 1`, the deterministic 400 surfaces as
    `RECEIVED_ERROR_FROM_REMOTE_IO_SERVER` rather than being retried away."""
    error = instance.query_and_get_error(
        "SELECT aiGenerate('bad request', map('credentials', 'ai_bad_request'))",
        settings={
            "ai_function_max_retries": 5,
        },
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error


def test_generate_server_error_is_retried(started_cluster):
    """Counterpart to the 400 case: an HTTP 500 is a transient/server-side error, so it IS retried
    (1 initial attempt + `ai_function_max_retries` retries), matching the url table function."""
    qid = unique_query_id("gen_500_retried")
    result = instance.query(
        "SELECT aiGenerate('server error', map('credentials', 'ai_error'))",
        settings={
            "ai_function_max_retries": 2,
            "ai_function_retry_initial_delay_ms": 1,  # keep the test fast
            "ai_function_throw_on_error": 0,
        },
        query_id=qid,
    )
    assert result.strip() == ""
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 3  # 1 + 2 retries
    assert int(events["rows_skipped"]) == 1


# ---------------------------------------------------------------------------
# The API-call quota bounds retries: `ai_function_max_api_calls_per_query` caps the
# total number of HTTP requests per query, including retried requests, so a flaky
# endpoint cannot dispatch `1 + ai_function_max_retries` requests for a single row/batch.
# ---------------------------------------------------------------------------


def test_generate_retry_respects_api_call_quota(started_cluster):
    """An HTTP 500 is retriable, but the API-call quota is enforced before every attempt — including
    retries. With `ai_function_max_api_calls_per_query = 1` and `ai_function_max_retries = 5`, only a
    single request is dispatched (the quota stops the retries), not `1 + 5`."""
    qid = unique_query_id("gen_quota_caps_retries")
    result = instance.query(
        "SELECT aiGenerate('server error', map('credentials', 'ai_error'))",
        settings={
            "ai_function_max_retries": 5,
            "ai_function_retry_initial_delay_ms": 1,  # keep the test fast
            "ai_function_max_api_calls_per_query": 1,
            "ai_function_throw_on_error": 0,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    assert result.strip() == ""
    events = get_profile_events(qid)
    # Without the per-attempt quota check this would be 6 (1 initial + 5 retries).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 1


def test_function_name_header(started_cluster):
    """The OpenAI provider tags every request with an `X-ClickHouse-AI-Function` header carrying the
    SQL name of the calling function, so the upstream endpoint can tell which function made the call.
    Covers the chat path (aiGenerate/aiClassify/aiExtract/aiTranslate) and the embedding path
    (aiEmbed, aiSimilarity)."""
    cases = [
        ("aiGenerate", "SELECT aiGenerate('hi', map('credentials', 'ai_mock'))"),
        (
            "aiClassify",
            "SELECT aiClassify('hi', ['a', 'b'], map('credentials', 'ai_mock'))",
        ),
        (
            "aiExtract",
            "SELECT aiExtract('hi', 'the price', map('credentials', 'ai_mock'))",
        ),
        (
            "aiTranslate",
            "SELECT aiTranslate('hi', 'French', map('credentials', 'ai_mock'))",
        ),
        (
            "aiEmbed",
            "SELECT aiEmbed('hi', 'test-embed-model', map('credentials', 'ai_embed'))",
        ),
        (
            "aiSimilarity",
            "SELECT aiSimilarity('cat', 'kitten', 'test-embed-model', map('credentials', 'ai_embed'))",
        ),
        (
            "aiRelevance",
            "SELECT aiRelevance('hi', 'a', map('credentials', 'ai_rerank'))",
        ),
    ]
    for name, query in cases:
        instance.query(query)
        assert last_request()["headers"].get("x-clickhouse-ai-function") == name


def test_query_id_header(started_cluster):
    """The OpenAI provider sends the `query_id` of the query that makes the request as the
    `X-ClickHouse-Query-Id` header and its `initial_query_id` as the `X-ClickHouse-Initial-Query-Id` header:
    on a remote shard the first is the shard's own query id, the second is the initiator's one.
    Covers the chat and the embedding paths."""
    local_cases = [
        "SELECT aiGenerate('hi', map('credentials', 'ai_mock'))",
        "SELECT aiEmbed('hi', 'test-embed-model', map('credentials', 'ai_embed'))",
    ]
    for i, query in enumerate(local_cases):
        qid = unique_query_id(f"query_id_header_{i}")
        instance.query(query, query_id=qid)
        headers = last_request()["headers"]
        assert headers.get("x-clickhouse-query-id") == qid
        assert headers.get("x-clickhouse-initial-query-id") == qid

    remote_cases = [
        "SELECT aiGenerate(toString(dummy), map('credentials', 'ai_mock')) FROM remote('127.0.0.2', system.one)",
        "SELECT aiEmbed(toString(dummy), 'test-embed-model', map('credentials', 'ai_embed')) FROM remote('127.0.0.2', system.one)",
    ]
    for i, query in enumerate(remote_cases):
        qid = unique_query_id(f"query_id_header_remote_{i}")
        instance.query(query, query_id=qid)
        headers = last_request()["headers"]
        sent_query_id = headers.get("x-clickhouse-query-id")
        assert sent_query_id and sent_query_id != qid
        assert headers.get("x-clickhouse-initial-query-id") == qid
        instance.query("SYSTEM FLUSH LOGS query_log")
        assert (
            instance.query(
                f"SELECT initial_query_id FROM system.query_log WHERE query_id = '{sent_query_id}' AND NOT is_initial_query AND type = 'QueryFinish'"
            ).strip()
            == qid
        )


def test_query_id_header_control_characters(started_cluster):
    """A query id from the native protocol can contain control characters. They are replaced with spaces
    in the `X-ClickHouse-Query-Id` and `X-ClickHouse-Initial-Query-Id` headers, so no extra header is injected."""
    suffix = uuid.uuid4().hex[:8]
    qid = f"query_id_crlf_{suffix}\r\nX-Injected: 1"
    instance.query("SELECT aiGenerate('hi', map('credentials', 'ai_mock'))", query_id=qid)
    instance.query("SYSTEM FLUSH LOGS query_log")
    assert (
        instance.query(
            f"SELECT count() FROM system.query_log WHERE query_id = 'query_id_crlf_{suffix}\\r\\nX-Injected: 1' AND type = 'QueryFinish'"
        ).strip()
        == "1"
    )
    headers = last_request()["headers"]
    assert headers.get("x-clickhouse-query-id") == f"query_id_crlf_{suffix}  X-Injected: 1"
    assert headers.get("x-clickhouse-initial-query-id") == f"query_id_crlf_{suffix}  X-Injected: 1"
    assert "x-injected" not in headers


def test_embed_retry_respects_api_call_quota(started_cluster):
    """The embedding path enforces the same per-attempt API-call quota: a retriable HTTP 500 is not
    retried past `ai_function_max_api_calls_per_query`."""
    qid = unique_query_id("embed_quota_caps_retries")
    result = instance.query(
        "SELECT aiEmbed('server error', 'test-embed-model', map('credentials', 'ai_embed_error'))",
        settings={
            "ai_function_max_retries": 5,
            "ai_function_retry_initial_delay_ms": 1,  # keep the test fast
            "ai_function_max_api_calls_per_query": 1,
            "ai_function_throw_on_error": 0,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    # The single live row is skipped (empty array) because its batch never succeeded.
    assert parse_embedding(result) == []
    events = get_profile_events(qid)
    # Without the per-attempt quota check this would be 6 (1 initial + 5 retries).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 1


def test_embed_const_nullable_operand(started_cluster):
    """`aiEmbed` reads its text via the same `isNullAt`/`getDataAt` path, so a `ColumnConst(ColumnNullable)`
    input works: a const NULL yields an empty array with no request, a const non-null value is embedded."""
    qid = unique_query_id("embed_const_null")
    null_result = instance.query(
        "SELECT aiEmbed(CAST(NULL AS Nullable(String)), 'test-embed-model', map('credentials', 'ai_embed'))",
        query_id=qid,
    )
    assert parse_embedding(null_result) == []
    # The const NULL yields `[]` locally, so no embedding request is made.
    assert int(get_profile_events(qid)["api_calls"]) == 0
    value_result = instance.query(
        "SELECT aiEmbed(CAST('cat' AS Nullable(String)), 'test-embed-model', map('credentials', 'ai_embed'))",
    )
    assert len(parse_embedding(value_result)) > 0


# ---------------------------------------------------------------------------
# aiSimilarity
# ---------------------------------------------------------------------------


def parse_nullable_float(s):
    """Parse a TabSeparated `Nullable(Float32)` cell; `\\N` -> None."""
    s = s.strip()
    return None if s == "\\N" else float(s)


def mock_embedding(text, dim):
    """Mirror of `make_embedding_vector` in mock_ai_server.py, to compute expected scores."""
    if not text:
        return [0.0] * dim
    return [round(((ord(text[i % len(text)]) * (i + 1)) % 1000) / 1000.0, 3) for i in range(dim)]


def expected_similarity(t1, t2, dim=4):
    """Cosine similarity of the two mock vectors, in [-1, 1] (matches the C++ function)."""
    import math

    a = mock_embedding(t1, dim)
    b = mock_embedding(t2, dim)
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0 or nb == 0:
        return None
    return max(-1.0, min(1.0, dot / (na * nb)))


def test_similarity_identical_is_one(started_cluster):
    """Identical texts score exactly 1.0 (cosine of a vector with itself)."""
    qid = unique_query_id("sim_identical")
    result = instance.query(
        "SELECT aiSimilarity('hello', 'hello', 'test-embed-model', map('credentials', 'ai_embed'))",
        query_id=qid,
    )
    assert parse_nullable_float(result) == pytest.approx(1.0, abs=1e-6)
    events = get_profile_events(qid)
    # Both operands are embedded in a single batch (one HTTP request).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 1


def test_similarity_matches_cosine_formula(started_cluster):
    """Two different texts score the exact cosine similarity value."""
    qid = unique_query_id("sim_formula")
    result = instance.query(
        "SELECT aiSimilarity('cat', 'kitten', 'test-embed-model', map('credentials', 'ai_embed'))",
        query_id=qid,
    )
    score = parse_nullable_float(result)
    assert score == pytest.approx(expected_similarity("cat", "kitten"), abs=1e-4)
    assert -1.0 <= score <= 1.0
    events = get_profile_events(qid)
    # `rows_processed` is row-level: one row produced one score, even though two texts were embedded.
    assert int(events["rows_processed"]) == 1


def test_similarity_uses_embedding_default_credentials(started_cluster):
    """With no `credentials` in the call, the embedding default-credentials setting is used end-to-end."""
    result = instance.query(
        "SELECT aiSimilarity('hello', 'hello', 'test-embed-model')",
        settings={"ai_function_embedding_default_credentials": "ai_embed"},
    )
    assert parse_nullable_float(result) == pytest.approx(1.0, abs=1e-6)


def test_similarity_rows_processed_is_row_level(started_cluster):
    """`rows_processed` counts rows that received a score, not embeddings — a row embeds up to two operands,
    so the two counts are not equal."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('a'), ('a')")
    qid = unique_query_id("sim_rows_processed")
    result = instance.query(
        "SELECT aiSimilarity(x, 'q', 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input ORDER BY x",
        query_id=qid,
    )
    scores = [parse_nullable_float(line) for line in result.strip().split("\n")]
    assert all(s == pytest.approx(expected_similarity("a", "q"), abs=1e-4) for s in scores)
    events = get_profile_events(qid)
    # The 3 rows embed 6 operands (x and 'q' per row) in a single batch, but all 3 rows receive a score,
    # so rows_processed counts rows (3), not embeddings (6).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 3


def test_similarity_null_and_empty_operands(started_cluster):
    """A NULL or empty operand yields a NULL score; the non-empty operands are embedded."""
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL), (''), ('hi')")
    qid = unique_query_id("sim_null_empty")
    result = instance.query(
        "SELECT aiSimilarity(x, 'hi', 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input_nullable ORDER BY x NULLS FIRST",
        query_id=qid,
    )
    scores = [parse_nullable_float(line) for line in result.strip().split("\n")]
    # NULL and '' -> NULL; 'hi' vs 'hi' -> 1.0.
    assert scores[0] is None
    assert scores[1] is None
    assert scores[2] == pytest.approx(1.0, abs=1e-6)
    events = get_profile_events(qid)
    # The non-empty operands are embedded in a single batch (one HTTP request).
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == 1


def test_similarity_with_dimensions(started_cluster):
    """`dimensions` is forwarded to the provider; the score is still computed over the larger vectors."""
    result = instance.query(
        "SELECT aiSimilarity('cat', 'kitten', 'test-embed-model', map('credentials', 'ai_embed', 'dimensions', '16'))",
    )
    score = parse_nullable_float(result)
    assert score == pytest.approx(expected_similarity("cat", "kitten", dim=16), abs=1e-4)


def test_similarity_error_graceful(started_cluster):
    """With `ai_function_throw_on_error = 0`, a failed embedding makes the score NULL, and the row is
    counted as skipped (row-level, not per embedding)."""
    qid = unique_query_id("sim_error_graceful")
    result = instance.query(
        "SELECT aiSimilarity('a', 'b', 'test-embed-model', map('credentials', 'ai_embed_error'))",
        settings={
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 0,
        },
        query_id=qid,
    )
    assert parse_nullable_float(result) is None
    events = get_profile_events(qid)
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 1


def test_similarity_error_throw(started_cluster):
    """By default, a provider embedding error propagates."""
    error = instance.query_and_get_error(
        "SELECT aiSimilarity('a', 'b', 'test-embed-model', map('credentials', 'ai_embed_error'))",
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error


def test_similarity_null_operand_skips_embedding(started_cluster):
    """A NULL operand forces the row to NULL locally, so the other operand is never embedded. Even with
    the default `ai_function_throw_on_error = 1` against a failing provider the query must not abort,
    because the would-be-failing embedding request is never issued for that row."""
    instance.query("TRUNCATE TABLE test_input_nullable")
    instance.query("INSERT INTO test_input_nullable VALUES (NULL)")
    qid = unique_query_id("sim_null_skip")
    result = instance.query(
        "SELECT aiSimilarity(x, 'server error', 'test-embed-model', map('credentials', 'ai_embed_error')) FROM test_input_nullable",
        query_id=qid,
    )
    assert parse_nullable_float(result) is None
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 0
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 0


def test_similarity_empty_input_table(started_cluster):
    """Zero-row input makes no API calls."""
    instance.query("TRUNCATE TABLE test_input")
    qid = unique_query_id("sim_zero_rows")
    result = instance.query(
        "SELECT aiSimilarity(x, x, 'test-embed-model', map('credentials', 'ai_embed')) FROM test_input",
        query_id=qid,
    )
    assert result.strip() == ""
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 0
    assert int(events["rows_processed"]) == 0


def test_similarity_pairs_never_cross_rows(started_cluster):
    """Each row is scored against its own two operands, never against a neighbouring row's text.

    The embedding list is gapped with respect to rows: a row whose operand is NULL or empty
    contributes no entry at all. A positional mapping (`inputs[2 * row]`) would therefore shift
    every row after the first skipped one onto a neighbour's text, and the batch boundary would
    shift it again. The texts are chosen so that the mock's vectors are far apart: a correct pair
    scores exactly 1.0, while every possible cross-row pairing scores at most 0.95.
    """
    instance.query("TRUNCATE TABLE test_input_pairs")
    instance.query(
        "INSERT INTO test_input_pairs VALUES "
        "(1, 'aa', 'aa'), (2, NULL, 'z0'), (3, 'z0', '0z'), (4, '0zh', ''), (5, '0zh', '0zh')"
    )
    qid = unique_query_id("sim_pairs")
    result = instance.query(
        "SELECT aiSimilarity(a, b, 'test-embed-model', map('credentials', 'ai_embed')) "
        "FROM test_input_pairs ORDER BY id",
        # 3 rows embed 2 operands each; a batch of 3 splits row 3's operands across two requests.
        settings={"ai_function_embedding_max_batch_size": 3},
        query_id=qid,
    )
    scores = [parse_nullable_float(line) for line in result.strip().split("\n")]
    expected = [
        expected_similarity("aa", "aa"),
        None,
        expected_similarity("z0", "0z"),
        None,
        expected_similarity("0zh", "0zh"),
    ]
    assert len(scores) == 5
    for score, want in zip(scores, expected):
        if want is None:
            assert score is None
        else:
            assert score == pytest.approx(want, abs=1e-4)
    # Rows 1 and 5 pair a text with itself, so anything but an exact 1.0 means a mispairing.
    assert scores[0] == pytest.approx(1.0, abs=1e-6)
    assert scores[4] == pytest.approx(1.0, abs=1e-6)
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == 3


def test_similarity_const_nullable_operand(started_cluster):
    """`ColumnConst(ColumnNullable)` operands (a NULL or a value cast to Nullable(String) as a literal)
    are read via the same `isNullAt`/`getDataAt` path: a const NULL yields NULL, and const non-null
    values embed and score normally."""
    qid = unique_query_id("sim_const_null")
    null_result = instance.query(
        "SELECT aiSimilarity(CAST(NULL AS Nullable(String)), 'hi', 'test-embed-model', map('credentials', 'ai_embed'))",
        query_id=qid,
    )
    assert parse_nullable_float(null_result) is None
    # The const NULL operand short-circuits the row, so no embedding request is made.
    assert int(get_profile_events(qid)["api_calls"]) == 0
    value_result = instance.query(
        "SELECT aiSimilarity(CAST('cat' AS Nullable(String)), CAST('kitten' AS Nullable(String)), 'test-embed-model', map('credentials', 'ai_embed'))",
    )
    assert parse_nullable_float(value_result) == pytest.approx(expected_similarity("cat", "kitten"), abs=1e-4)


# ---------------------------------------------------------------------------
# aiRelevance
# ---------------------------------------------------------------------------


def expected_rerank_score(query, document):
    """Mirror of `rerank_score` in mock_ai_server.py: Jaccard similarity over lowercase word sets."""
    q_words = set(query.lower().split())
    d_words = set(document.lower().split())
    if not q_words or not d_words:
        return 0.0
    union = q_words | d_words
    return round(len(q_words & d_words) / len(union), 4) if union else 0.0


RELEVANCE_DOCUMENTS = [
    "Berlin is in Germany",
    "capital of France",
    "the capital of Spain",
    "Paris is the capital of France",
    "Sourdough needs time and patience",
]


def fill_relevance_docs(documents=RELEVANCE_DOCUMENTS):
    """(Re)create `relevance_docs (id, text)` holding `documents` with 1-based ids."""
    instance.query("DROP TABLE IF EXISTS relevance_docs")
    instance.query(
        "CREATE TABLE relevance_docs (id UInt32, text String) ENGINE = MergeTree ORDER BY id"
    )
    instance.query(
        "INSERT INTO relevance_docs VALUES "
        + ", ".join(f"({i + 1}, '{doc}')" for i, doc in enumerate(documents))
    )


def test_relevance_scores(started_cluster):
    """With a constant query, every document of the block shares one request, sent in row order.
    Each row gets its own document's score, whatever position the provider ranked it at: the mock
    returns results sorted by score, not in input order, so a mix-up of `index` would show here.
    """
    query = "capital of France"
    fill_relevance_docs()
    qid = unique_query_id("relevance_scores")
    result = instance.query(
        f"SELECT id, aiRelevance('{query}', text, map('credentials', 'ai_rerank')) "
        "FROM relevance_docs ORDER BY id SETTINGS max_threads = 1",
        query_id=qid,
    )
    rows = [line.split("\t") for line in result.strip().splitlines()]
    assert [int(id_) for id_, _ in rows] == list(range(1, len(RELEVANCE_DOCUMENTS) + 1))
    for id_, score in rows:
        assert parse_nullable_float(score) == pytest.approx(
            expected_rerank_score(query, RELEVANCE_DOCUMENTS[int(id_) - 1]), abs=1e-4
        )
    body = json.loads(last_request()["body"])
    assert body["query"] == query
    assert body["model"] == "test-rerank-model"
    assert body["documents"] == RELEVANCE_DOCUMENTS
    assert "top_n" not in body
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["rows_processed"]) == len(RELEVANCE_DOCUMENTS)
    assert int(events["rows_skipped"]) == 0
    # Cohere bills `search_units` and reports no tokens, so nothing is fed to the token quota tracker.
    assert int(events["input_tokens"]) == 0
    assert int(events["output_tokens"]) == 0
    assert int(events["rerank_units"]) == 1


def test_relevance_retries_on_truncated_body(started_cluster):
    """A connection that fails in the middle of the response body, after `200 OK`, is a transport
    error and is retried; it must not surface as a non-retriable parse error of the partial body."""
    query = "capital of France"
    fill_relevance_docs()
    set_flaky(1)
    qid = unique_query_id("relevance_truncated_body")
    try:
        result = instance.query(
            f"SELECT id, aiRelevance('{query}', text, map('credentials', 'ai_rerank_flaky_body')) "
            "FROM relevance_docs ORDER BY id",
            settings={"ai_function_max_retries": 2, "ai_function_retry_initial_delay_ms": 1, "max_threads": 1},
            query_id=qid,
        )
    finally:
        set_flaky(0)
    rows = [line.split("\t") for line in result.strip().splitlines()]
    assert len(rows) == len(RELEVANCE_DOCUMENTS)
    for id_, score in rows:
        assert parse_nullable_float(score) == pytest.approx(
            expected_rerank_score(query, RELEVANCE_DOCUMENTS[int(id_) - 1]), abs=1e-4
        )
    events = get_profile_events(qid)
    # The truncated attempt and the successful retry of the single batch.
    assert int(events["api_calls"]) == 2
    assert int(events["rows_processed"]) == len(RELEVANCE_DOCUMENTS)
    retried, failed, throttled = _request_outcome_events(qid)
    assert (retried, failed, throttled) == (1, 0, 0)


def test_relevance_groups_rows_by_query(started_cluster):
    """Rows are scored against their own query: rows sharing a query share requests, and each
    distinct query gets its own. Interleaved queries exercise the grouping, and a batch size of 2
    splits one query's documents across several batches, in flight at the same time, so each score
    must still land on its own row."""
    rows = [
        ("capital of France", "Paris is the capital of France"),
        ("capital of Spain", "the capital of Spain"),
        ("capital of France", "Berlin is in Germany"),
        ("capital of Spain", "capital of France"),
        ("capital of France", "the capital of Spain"),
    ]
    instance.query("DROP TABLE IF EXISTS relevance_pairs")
    instance.query(
        "CREATE TABLE relevance_pairs (id UInt32, q String, d String) ENGINE = MergeTree ORDER BY id"
    )
    instance.query(
        "INSERT INTO relevance_pairs VALUES "
        + ", ".join(f"({i}, '{q}', '{d}')" for i, (q, d) in enumerate(rows))
    )
    qid = unique_query_id("relevance_groups")
    result = instance.query(
        "SELECT id, aiRelevance(q, d, map('credentials', 'ai_rerank')) FROM relevance_pairs ORDER BY id "
        "SETTINGS max_threads = 1, ai_function_rerank_max_batch_size = 2, "
        "ai_function_max_concurrent_requests_per_thread = 4",
        query_id=qid,
    )
    lines = result.strip().splitlines()
    assert len(lines) == len(rows)
    for line, (q, d) in zip(lines, rows):
        _, score = line.split("\t")
        assert parse_nullable_float(score) == pytest.approx(
            expected_rerank_score(q, d), abs=1e-4
        )
    # 'capital of France': 3 documents -> 2 batches; 'capital of Spain': 2 documents -> 1 batch.
    assert int(get_profile_events(qid)["api_calls"]) == 3
    instance.query("DROP TABLE relevance_pairs")


def test_relevance_order_by_limit_across_blocks(started_cluster):
    """The intended usage: `ORDER BY aiRelevance(...) DESC LIMIT n` over pre-filtered candidates.
    Tiny blocks and batches spread the rows across many requests, and the global order must still be
    correct, which relies on scores from different requests being comparable.

    The 'cooking' rows are more relevant to the query than the worst 'geography' row, so their
    absence from the result proves only the `WHERE` candidates were scored."""
    instance.query("DROP TABLE IF EXISTS relevance_catalog")
    instance.query(
        "CREATE TABLE relevance_catalog (url String, category String, text String) "
        "ENGINE = MergeTree ORDER BY url"
    )
    # Against the query 'capital of France' (word set {capital, of, france}), the mock's Jaccard
    # scores are: paris -> 0.5, berlin -> 0.25, eiffel -> 0.125, baguette -> 0.2222, sourdough -> 0.
    instance.query("""
        INSERT INTO relevance_catalog VALUES
        ('https://example.com/paris', 'geography', 'Paris is the capital of France'),
        ('https://example.com/berlin', 'geography', 'Berlin is the capital of Germany'),
        ('https://example.com/eiffel', 'geography', 'The Eiffel Tower stands in France'),
        ('https://example.com/baguette', 'cooking', 'A baguette is the pride of France'),
        ('https://example.com/sourdough', 'cooking', 'Sourdough needs time and patience')
        """)
    try:
        qid = unique_query_id("relevance_order_by")
        result = instance.query(
            """
            SELECT url, aiRelevance('capital of France', text, map('credentials', 'ai_rerank')) AS score
            FROM relevance_catalog
            WHERE category = 'geography'
            ORDER BY score DESC
            LIMIT 2
            """,
            settings={"max_block_size": 1, "ai_function_rerank_max_batch_size": 1},
            query_id=qid,
        )
        rows = [line.split("\t") for line in result.strip().splitlines()]
        assert [url for url, _ in rows] == [
            "https://example.com/paris",
            "https://example.com/berlin",
        ]
        # Only the 3 'geography' candidates were scored, each in its own request.
        events = get_profile_events(qid)
        assert int(events["api_calls"]) == 3
        assert int(events["rows_processed"]) == 3
    finally:
        instance.query("DROP TABLE IF EXISTS relevance_catalog")


def test_relevance_token_billing_profile_events(started_cluster):
    """`ai_function_rerank_max_batch_size` splits the documents across requests, and the units in
    `meta.billed_units` of a Cohere-compatible endpoint are accumulated across them. Mock bills one
    search unit per request, `len(query) + sum(len(documents))` input tokens and one output token per
    result."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('bb'), ('ccc')")
    qid = unique_query_id("relevance_tokens")
    instance.query(
        "SELECT aiRelevance('q', x, map('credentials', 'ai_rerank_tokens')) FROM test_input",
        settings={"ai_function_rerank_max_batch_size": 2, "max_threads": 1},
        query_id=qid,
    )
    events = get_profile_events(qid)
    # Batches: ['a', 'bb'] and ['ccc'].
    assert int(events["api_calls"]) == 2
    assert int(events["input_tokens"]) == (1 + 1 + 2) + (1 + 3)
    assert int(events["output_tokens"]) == 2 + 1
    assert int(events["rerank_units"]) == 2
    assert int(events["rows_processed"]) == 3


def test_relevance_input_token_quota_throw(started_cluster):
    """Reported input tokens count towards `ai_function_max_input_tokens_per_query`: the first batch
    (1 + 1 tokens) exhausts a limit of 2, so the second batch is never sent. Requests go out one at a
    time, because tokens are only known once a response arrives."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b'), ('c')")
    qid = unique_query_id("relevance_input_quota")
    error = instance.query_and_get_error(
        "SELECT aiRelevance('q', x, map('credentials', 'ai_rerank_tokens')) FROM test_input",
        settings={
            "ai_function_rerank_max_batch_size": 1,
            "ai_function_max_input_tokens_per_query": 2,
            "ai_function_throw_on_quota_exceeded": 1,
            "ai_function_max_concurrent_requests_per_thread": 1,
            "max_threads": 1,
        },
        query_id=qid,
    )
    assert "LIMIT_EXCEEDED" in error
    assert "input token limit" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 1 + 1


def test_relevance_output_token_quota_skip(started_cluster):
    """Reported output tokens count towards `ai_function_max_output_tokens_per_query`. With
    `ai_function_throw_on_quota_exceeded = 0`, rows after the limit is hit are skipped as NULL.
    Requests go out one at a time, because tokens are only known once a response arrives.
    """
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b'), ('c')")
    qid = unique_query_id("relevance_output_quota")
    result = instance.query(
        "SELECT aiRelevance('a', x, map('credentials', 'ai_rerank_tokens')) FROM test_input",
        settings={
            "ai_function_rerank_max_batch_size": 1,
            "ai_function_max_output_tokens_per_query": 1,
            "ai_function_throw_on_quota_exceeded": 0,
            "ai_function_max_concurrent_requests_per_thread": 1,
            "max_threads": 1,
        },
        query_id=qid,
    )
    assert [parse_nullable_float(v) for v in result.split()] == [1.0, None, None]
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["output_tokens"]) == 1
    assert int(events["rows_processed"]) == 1
    assert int(events["rows_skipped"]) == 2


def test_relevance_malformed_response_records_tokens(started_cluster):
    """A `200` body with duplicate `index` values is rejected. It was billed, so its tokens must still
    reach `system.query_log` and `AIQuotaTracker`."""
    qid = unique_query_id("relevance_malformed_tokens")
    error = instance.query_and_get_error(
        "SELECT aiRelevance('q', arrayJoin(['doc1', 'doc2']), map('credentials', 'ai_rerank_tokens_dup_index'))",
        settings={"ai_function_max_retries": 0},
        query_id=qid,
    )
    assert "MALFORMED_AI_PROVIDER_RESPONSE" in error
    assert "duplicates an earlier entry" in error
    events = get_profile_events(qid, query_type="ExceptionWhileProcessing")
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 1 + 8
    assert int(events["output_tokens"]) == 2
    assert int(events["rerank_units"]) == 1


def test_relevance_null_and_empty_operands(started_cluster):
    """A NULL or empty query or document has nothing to score: no HTTP call, result is NULL."""
    instance.query("DROP TABLE IF EXISTS relevance_nullable")
    instance.query(
        "CREATE TABLE relevance_nullable (id UInt32, q Nullable(String), d Nullable(String)) "
        "ENGINE = MergeTree ORDER BY id"
    )
    instance.query(
        "INSERT INTO relevance_nullable VALUES "
        "(1, NULL, 'a'), (2, 'a', NULL), (3, '', 'a'), (4, 'a', ''), (5, 'a', 'a')"
    )
    qid = unique_query_id("relevance_null")
    result = instance.query(
        "SELECT aiRelevance(q, d, map('credentials', 'ai_rerank')) FROM relevance_nullable ORDER BY id",
        query_id=qid,
    )
    assert [parse_nullable_float(v) for v in result.split()] == [
        None,
        None,
        None,
        None,
        1.0,
    ]
    assert json.loads(last_request()["body"])["documents"] == ["a"]
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1  # only the complete row dispatched a request
    assert int(events["rows_processed"]) == 1
    assert int(events["rows_skipped"]) == 0
    instance.query("DROP TABLE relevance_nullable")


@pytest.mark.parametrize(
    "call, settings, expected_model",
    [
        # `map('model', ...)` overrides the collection's model.
        pytest.param(
            "aiRelevance('hi', 'a', map('credentials', 'ai_rerank', 'model', 'override-rerank-model'))",
            {},
            "override-rerank-model",
            id="map_override",
        ),
        # An explicitly empty `model` overrides it too and is sent as-is: whether a model is
        # required is left to the provider's endpoint.
        pytest.param(
            "aiRelevance('hi', 'a', map('credentials', 'ai_rerank', 'model', ''))",
            {},
            "",
            id="empty_map_override",
        ),
        # With no `credentials` in the call, `ai_function_rerank_default_credentials` is used,
        # including the collection's `model`.
        pytest.param(
            "aiRelevance('hi', 'a')",
            {"ai_function_rerank_default_credentials": "ai_rerank"},
            "test-rerank-model",
            id="default_credentials",
        ),
    ],
)
def test_relevance_model_forwarded(started_cluster, call, settings, expected_model):
    """The resolved `model` reaches the request body."""
    instance.query(f"SELECT {call}", settings=settings)
    assert json.loads(last_request()["body"])["model"] == expected_model


def test_relevance_provider_error(started_cluster):
    """By default, a provider error propagates. With `ai_function_throw_on_error = 0`, a failed request
    yields NULL for every row of its batch."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b')")
    error = instance.query_and_get_error(
        "SELECT aiRelevance('hi', x, map('credentials', 'ai_rerank_error')) FROM test_input",
        settings={"ai_function_max_retries": 0},
    )
    assert "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER" in error
    qid = unique_query_id("relevance_error_graceful")
    result = instance.query(
        "SELECT aiRelevance('hi', x, map('credentials', 'ai_rerank_error')) FROM test_input",
        settings={"ai_function_throw_on_error": 0, "ai_function_max_retries": 0},
        query_id=qid,
    )
    assert [parse_nullable_float(v) for v in result.split()] == [None, None]
    events = get_profile_events(qid)
    assert int(events["rows_processed"]) == 0
    assert int(events["rows_skipped"]) == 2


@pytest.mark.parametrize(
    "collection, message",
    [
        # The response must score every document: one missing is rejected rather than left NULL.
        ("ai_rerank_drop_last", "has 2 entries, expected 3"),
        # A result without `relevance_score` is rejected rather than scored as 0.
        ("ai_rerank_no_score", "missing 'relevance_score'"),
    ],
)
def test_relevance_malformed_response_rejected(started_cluster, collection, message):
    error = instance.query_and_get_error(
        f"SELECT aiRelevance('hi', arrayJoin(['a', 'b', 'c']), map('credentials', '{collection}'))",
        settings={"ai_function_max_retries": 0},
    )
    assert "MALFORMED_AI_PROVIDER_RESPONSE" in error
    assert message in error


# ---------------------------------------------------------------------------
# How many API calls a query shape issues
#
# These assert `AIAPICalls`, not output: the count is a property of the planner and the
# row loop, and it is what an implementation that evaluated AI functions lazily would
# change. Exact integers, so they hold on any host given the pinned settings.
# ---------------------------------------------------------------------------

LAZY_ROWS = 64
LAZY_BLOCK = 16
LAZY_DISTINCT = 4
CHAT_CALL = "aiClassify(x, ['positive','negative','neutral'], map('credentials', 'ai_mock'))"
EMBED_CALL = "aiEmbed(x, 'test-embed-model', map('credentials', 'ai_embed'))"


@pytest.fixture(scope="module")
def call_count_tables(started_cluster):
    """One-part tables for the call-count scenarios, plus a duplicate-heavy one."""
    instance.query("DROP TABLE IF EXISTS lazy_rows SYNC")
    instance.query(
        "CREATE TABLE lazy_rows (id UInt32, x String) ENGINE = MergeTree ORDER BY id"
    )
    instance.query(
        f"INSERT INTO lazy_rows SELECT number, concat('row ', toString(number)) "
        f"FROM numbers({LAZY_ROWS})"
    )
    instance.query("OPTIMIZE TABLE lazy_rows FINAL")

    instance.query("DROP TABLE IF EXISTS lazy_dup SYNC")
    instance.query(
        "CREATE TABLE lazy_dup (id UInt32, x String) ENGINE = MergeTree ORDER BY id"
    )
    instance.query(
        f"INSERT INTO lazy_dup SELECT number, concat('dup ', toString(number % "
        f"{LAZY_DISTINCT})) FROM numbers({LAZY_ROWS})"
    )
    instance.query("OPTIMIZE TABLE lazy_dup FINAL")
    yield
    instance.query("DROP TABLE IF EXISTS lazy_rows SYNC")
    instance.query("DROP TABLE IF EXISTS lazy_dup SYNC")


def run_and_count_calls(sql, prefix, extra_settings=None):
    """Run `sql` and return the number of provider requests it issued."""
    settings = {"max_block_size": LAZY_BLOCK, "max_threads": 1}
    # `preferred_block_size_bytes` can split a block below `max_block_size` on its own.
    settings["preferred_block_size_bytes"] = 0
    if extra_settings:
        settings.update(extra_settings)
    qid = unique_query_id(prefix)
    instance.query(sql, settings=settings, query_id=qid)
    return int(get_profile_events(qid)["api_calls"])


# `expected` is what the implementation does today; `ideal` is what a maximally lazy
# implementation would do. They differ only for dedup: the AI call result cache is disabled
# for these tests, so identical inputs are embedded once per row.
@pytest.mark.parametrize(
    "case, sql, expected, ideal, settings",
    [
        (
            "filter",
            f"SELECT {CHAT_CALL} FROM lazy_rows WHERE id % 8 = 0 FORMAT Null",
            LAZY_ROWS // 8,
            LAZY_ROWS // 8,
            {},
        ),
        (
            "limit",
            f"SELECT {CHAT_CALL} FROM lazy_rows LIMIT 5 FORMAT Null",
            5,
            5,
            {},
        ),
        (
            "order_by_limit",
            f"SELECT {CHAT_CALL} FROM lazy_rows ORDER BY id LIMIT 5 FORMAT Null",
            5,
            5,
            {},
        ),
        (
            "ai_predicate_last",
            f"SELECT count() FROM lazy_rows WHERE id % 8 = 0 AND {CHAT_CALL} = 'positive' "
            f"FORMAT Null",
            LAZY_ROWS // 8,
            LAZY_ROWS // 8,
            {},
        ),
        (
            "short_circuit_if",
            f"SELECT if(id % 8 = 0, {CHAT_CALL}, '') FROM lazy_rows FORMAT Null",
            LAZY_ROWS // 8,
            LAZY_ROWS // 8,
            {"short_circuit_function_evaluation": "force_enable"},
        ),
        (
            "prewhere",
            f"SELECT {CHAT_CALL} FROM lazy_rows PREWHERE id % 8 = 0 FORMAT Null",
            LAZY_ROWS // 8,
            LAZY_ROWS // 8,
            {},
        ),
        (
            # Batch size 1 makes one request per input, so the count can show dedup.
            # It does not: every row is embedded even though there are four distinct values.
            "no_dedup_of_identical_inputs",
            f"SELECT {EMBED_CALL} FROM lazy_dup FORMAT Null",
            LAZY_ROWS,
            LAZY_DISTINCT,
            {"ai_function_embedding_max_batch_size": 1},
        ),
        (
            # The control for the case above: deduplicating in SQL costs four requests.
            "distinct_subquery_control",
            f"SELECT {EMBED_CALL} FROM (SELECT DISTINCT x FROM lazy_dup) FORMAT Null",
            LAZY_DISTINCT,
            LAZY_DISTINCT,
            {"ai_function_embedding_max_batch_size": 1},
        ),
        (
            # Common subexpression elimination: `aiEmbed` is deterministic, so evaluating
            # it in both the filter and the projection must not double the requests.
            "cse_filter_and_projection",
            f"SELECT {EMBED_CALL} FROM lazy_rows WHERE length({EMBED_CALL}) > 0 FORMAT Null",
            LAZY_ROWS,
            LAZY_ROWS,
            {"ai_function_embedding_max_batch_size": 1},
        ),
    ],
)
def test_api_call_count_per_query_shape(call_count_tables, case, sql, expected, ideal, settings):
    calls = run_and_count_calls(sql, f"calls_{case}", settings)
    assert calls == expected, (
        f"{case}: {calls} API calls, expected {expected} (a maximally lazy implementation "
        f"would issue {ideal})"
    )


def _create_quota_parts(name, parts=8, rows_per_part=8, index_granularity=None):
    """Create a MergeTree table of `parts` unmerged parts (merges stopped) so a scan over it
    produces several blocks - the shape needed to tell a per-query quota from a per-block one.
    A single-part table cannot: one block is one allowance. `SYSTEM STOP MERGES` keeps a
    background merge from collapsing the parts before the scan and masking the difference.

    `index_granularity` pins a small, fixed granule size (adaptive granularity disabled) so the
    number of marks is deterministic - needed when a test relies on the read pool splitting the
    scan across threads, which is driven by mark count."""
    instance.query(f"DROP TABLE IF EXISTS {name} SYNC")
    create = f"CREATE TABLE {name} (id UInt32, x String) ENGINE = MergeTree ORDER BY id"
    if index_granularity is not None:
        create += f" SETTINGS index_granularity = {index_granularity}, index_granularity_bytes = 0"
    instance.query(create)
    instance.query(f"SYSTEM STOP MERGES {name}")
    for part in range(parts):
        base = part * rows_per_part
        instance.query(
            f"INSERT INTO {name} SELECT number + {base}, "
            f"concat('row ', toString(number + {base})) FROM numbers({rows_per_part})"
        )


# `max_block_size` = 8 with 8-row parts gives one block per part, so a per-block tracker
# reaches at most 8 (< the caps below) and never fires, while a per-query tracker accumulates
# across all 64 rows.
_QUOTA_SCOPE_SETTINGS = {
    "max_block_size": 8,
    "max_threads": 1,
    "preferred_block_size_bytes": 0,
}


def test_api_call_quota_is_per_query(started_cluster):
    """`ai_function_max_api_calls_per_query` must bound the query, not each block of it.

    The tracker is shared per query (owned by the query `Context`), so every block and every
    pipeline stream draws on one allowance. It used to be a stack local in `executeImpl` with
    no shared state, so each block started with a fresh allowance and the effective ceiling
    grew with the data.
    """
    limit = 10
    _create_quota_parts("quota_parts")
    try:
        qid = unique_query_id("quota_scope")
        instance.query(
            f"SELECT {CHAT_CALL} FROM quota_parts FORMAT Null",
            settings={
                **_QUOTA_SCOPE_SETTINGS,
                "ai_function_max_api_calls_per_query": limit,
                "ai_function_throw_on_quota_exceeded": 0,
            },
            query_id=qid,
        )
        calls = int(get_profile_events(qid)["api_calls"])
    finally:
        instance.query("DROP TABLE IF EXISTS quota_parts SYNC")

    assert calls <= limit, (
        f"{calls} API calls with ai_function_max_api_calls_per_query = {limit}: the quota "
        "is tracked per executeImpl call, so the query spent a multiple of its own cap"
    )


def test_api_call_quota_throws_per_query(started_cluster):
    """With `ai_function_throw_on_quota_exceeded = 1` (the default) the query must raise once
    the per-query call quota is reached. No single 8-row block reaches the cap of 10, so a
    per-block tracker never throws and the query completes; the per-query tracker throws."""
    _create_quota_parts("quota_throw")
    try:
        error = instance.query_and_get_error(
            f"SELECT {CHAT_CALL} FROM quota_throw FORMAT Null",
            settings={
                **_QUOTA_SCOPE_SETTINGS,
                "ai_function_max_api_calls_per_query": 10,
                "ai_function_throw_on_quota_exceeded": 1,
            },
        )
    finally:
        instance.query("DROP TABLE IF EXISTS quota_throw SYNC")

    assert "AI API call limit reached" in error, error


def test_input_token_quota_is_per_query(started_cluster):
    """`ai_function_max_input_tokens_per_query` must bound the query too. The mock reports
    `prompt_tokens = 10` per chat call, so a per-block tracker tops out at 80 tokens per 8-row
    block (< the 100-token cap) and never fires, while the per-query tracker stops the scan."""
    limit = 100
    _create_quota_parts("quota_tokens")
    try:
        qid = unique_query_id("quota_tokens")
        instance.query(
            f"SELECT {CHAT_CALL} FROM quota_tokens FORMAT Null",
            settings={
                # One request at a time, so the token quota is seen before the next request.
                "ai_function_max_concurrent_requests_per_thread": 1,
                **_QUOTA_SCOPE_SETTINGS,
                "ai_function_max_input_tokens_per_query": limit,
                "ai_function_throw_on_quota_exceeded": 0,
            },
            query_id=qid,
        )
        input_tokens = int(get_profile_events(qid)["input_tokens"])
    finally:
        instance.query("DROP TABLE IF EXISTS quota_tokens SYNC")

    assert input_tokens <= limit, (
        f"{input_tokens} input tokens with ai_function_max_input_tokens_per_query = {limit}: "
        "the quota is tracked per executeImpl call, so the query spent a multiple of its cap"
    )


def test_api_call_quota_holds_under_concurrency(started_cluster):
    """The API-call cap must hold when several pipeline threads reserve slots against the shared
    tracker at once. The slot is claimed with an atomic bounded increment (`tryReserveApiCall`), so
    two threads cannot both pass a stale check and overshoot.

    The table has enough marks (small pinned granularity over 16 parts) that the read pool hands the
    scan - and thus the AI function - to several threads under `max_threads = 8`. `peak_threads_usage`
    from `system.query_log` is the count of threads that ran simultaneously; asserting it is > 1
    means a green result proves the concurrent reservation path was exercised, not that the scan
    happened to collapse to one stream. The query wants 2048 calls but must make at most `limit`."""
    limit = 10
    _create_quota_parts("quota_concurrent", parts=16, rows_per_part=128, index_granularity=8)
    try:
        qid = unique_query_id("quota_concurrent")
        instance.query(
            f"SELECT {CHAT_CALL} FROM quota_concurrent FORMAT Null",
            settings={
                "max_block_size": 8,
                "max_threads": 8,
                "ai_function_max_api_calls_per_query": limit,
                "ai_function_throw_on_quota_exceeded": 0,
            },
            query_id=qid,
        )
        events = get_profile_events(qid)
        calls = int(events["api_calls"])
        peak_threads = int(events["peak_threads"])
    finally:
        instance.query("DROP TABLE IF EXISTS quota_concurrent SYNC")

    assert peak_threads > 1, (
        f"query peaked at {peak_threads} simultaneous thread(s); the concurrent reservation path was "
        "not exercised, so this test would not catch a check-then-act overshoot"
    )
    assert calls <= limit, (
        f"{calls} API calls with ai_function_max_api_calls_per_query = {limit} and {peak_threads} peak "
        "threads: concurrent streams overshot the per-query cap"
    )


def test_api_call_quota_ignores_subquery_settings(started_cluster):
    """`ai_function_max_*_per_query` is read from the top-level query context, so a nested
    subquery's own `SETTINGS` override of it does not apply: the whole query shares one budget
    seeded from the outer settings. A subquery runs in a copied child context carrying its own
    settings, but the quota tracker lives on the query context, so those overrides are ignored."""
    _create_quota_parts("quota_levels")  # 8 parts x 8 rows = 64 rows, one API call per row
    try:
        # The subquery caps at 5, the outer query at 20. A result of 20 shows the outer
        # (query-context) value governs; the subquery override (which would give 5, as would a
        # min-of-both rule) is ignored.
        qid = unique_query_id("quota_levels_outer_wins")
        instance.query(
            f"SELECT c FROM (SELECT {CHAT_CALL} AS c FROM quota_levels "
            "SETTINGS ai_function_max_api_calls_per_query = 5) FORMAT Null",
            settings={
                **_QUOTA_SCOPE_SETTINGS,
                "ai_function_max_api_calls_per_query": 20,
                "ai_function_throw_on_quota_exceeded": 0,
            },
            query_id=qid,
        )
        outer_wins = int(get_profile_events(qid)["api_calls"])

        # The quota is set only in the subquery; the outer query leaves it at the default (0 -
        # no limit). The subquery cap is ignored, so all 64 rows run rather than stopping at 5 -
        # a quota set only in a subquery has no effect.
        qid = unique_query_id("quota_levels_subquery_only")
        instance.query(
            f"SELECT c FROM (SELECT {CHAT_CALL} AS c FROM quota_levels "
            "SETTINGS ai_function_max_api_calls_per_query = 5) FORMAT Null",
            settings={
                **_QUOTA_SCOPE_SETTINGS,
                "ai_function_throw_on_quota_exceeded": 0,
            },
            query_id=qid,
        )
        subquery_only = int(get_profile_events(qid)["api_calls"])
    finally:
        instance.query("DROP TABLE IF EXISTS quota_levels SYNC")

    assert outer_wins == 20, (
        f"expected the top-level cap (20) to govern, got {outer_wins}: a subquery-scoped SETTINGS "
        "override of ai_function_max_api_calls_per_query must not change the query budget"
    )
    assert subquery_only == 64, (
        f"expected all 64 rows to run (a quota set only in the subquery is ignored), got {subquery_only}"
    )


SLOW_CHAT_CALL = "aiClassify(toString(number), ['positive','negative'], map('credentials', 'ai_slow'))"
SLOW_EMBED_CALL = "aiEmbed(toString(number), 'test-model', map('credentials', 'ai_embed_slow'))"
SLOW_RERANK_CALL = "aiRelevance('q', toString(number), map('credentials', 'ai_rerank_slow'))"


def _concurrency_stats():
    return json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://localhost:{MOCK_PORT}/concurrency"]
        )
    )


def _reset_concurrency():
    instance.exec_in_container(
        ["curl", "-s", f"http://localhost:{MOCK_PORT}/reset-concurrency"]
    )


def _observe_concurrency(call, concurrency, rows, expected_requests, extra_settings=None):
    """Run `call` over `rows` rows at the given `ai_function_max_concurrent_requests_per_thread` and return
    the high-water mark of requests the mock saw in flight at the same time."""
    _reset_concurrency()
    qid = unique_query_id(f"ai_concurrency_{concurrency}")
    instance.query(
        f"SELECT {call} FROM numbers({rows}) FORMAT Null",
        settings={
            "ai_function_max_concurrent_requests_per_thread": concurrency,
            **(extra_settings or {}),
        },
        query_id=qid,
    )
    stats = _concurrency_stats()
    assert stats["requests"] == expected_requests, (
        f"expected {expected_requests} requests, got {stats['requests']} at "
        f"ai_function_max_concurrent_requests_per_thread={concurrency}"
    )
    assert int(get_profile_events(qid)["api_calls"]) == expected_requests
    return stats["max_concurrency"]


def test_max_concurrent_requests_controls_requests_in_flight(started_cluster):
    """`ai_function_max_concurrent_requests_per_thread` decides how many provider requests a text AI function
    has in flight, and nothing else does: the same query shape and the same data give one request
    at a time at 1, and several at 8."""
    one = _observe_concurrency(SLOW_CHAT_CALL, concurrency=1, rows=16, expected_requests=16)
    many = _observe_concurrency(SLOW_CHAT_CALL, concurrency=8, rows=16, expected_requests=16)

    assert one == 1, (
        f"ai_function_max_concurrent_requests_per_thread=1 must issue requests one at a time, saw {one} in flight"
    )
    assert 2 <= many <= 8, (
        f"ai_function_max_concurrent_requests_per_thread=8 must overlap requests without exceeding the "
        f"limit, saw {many} in flight"
    )


def test_max_concurrent_requests_applies_to_embeddings(started_cluster):
    """The same setting governs the embedding path, where the unit in flight is a batch of texts
    rather than a row: 16 rows at a batch size of 2 are 8 requests."""
    batching = {"ai_function_embedding_max_batch_size": 2}
    one = _observe_concurrency(
        SLOW_EMBED_CALL, concurrency=1, rows=16, expected_requests=8, extra_settings=batching
    )
    many = _observe_concurrency(
        SLOW_EMBED_CALL, concurrency=4, rows=16, expected_requests=8, extra_settings=batching
    )

    assert one == 1, (
        f"ai_function_max_concurrent_requests_per_thread=1 must issue batches one at a time, saw {one} in flight"
    )
    assert 2 <= many <= 4, (
        f"ai_function_max_concurrent_requests_per_thread=4 must overlap batches without exceeding the "
        f"limit, saw {many} in flight"
    )


def test_max_concurrent_requests_applies_to_reranking(started_cluster):
    """The same setting governs `aiRelevance`, where the unit in flight is a batch of documents
    scored against one query: 16 rows at a batch size of 2 are 8 requests."""
    batching = {"ai_function_rerank_max_batch_size": 2}
    one = _observe_concurrency(
        SLOW_RERANK_CALL, concurrency=1, rows=16, expected_requests=8, extra_settings=batching
    )
    many = _observe_concurrency(
        SLOW_RERANK_CALL, concurrency=4, rows=16, expected_requests=8, extra_settings=batching
    )

    assert one == 1, (
        f"ai_function_max_concurrent_requests_per_thread=1 must issue batches one at a time, saw {one} in flight"
    )
    assert 2 <= many <= 4, (
        f"ai_function_max_concurrent_requests_per_thread=4 must overlap batches without exceeding the "
        f"limit, saw {many} in flight"
    )


def test_max_concurrent_requests_keeps_api_call_quota_exact(started_cluster):
    """Concurrency must not let the API-call quota drift: a slot is reserved before each request is
    dispatched, so the cap stays exact no matter how many requests are in flight."""
    _reset_concurrency()
    qid = unique_query_id("ai_concurrency_quota")
    instance.query(
        f"SELECT {SLOW_CHAT_CALL} FROM numbers(64) FORMAT Null",
        settings={
            "ai_function_max_concurrent_requests_per_thread": 8,
            "ai_function_max_api_calls_per_query": 5,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    stats = _concurrency_stats()
    assert stats["requests"] == 5, (
        f"the provider saw {stats['requests']} requests, but ai_function_max_api_calls_per_query = 5 "
        "is an exact cap even with concurrent requests"
    )
    assert int(get_profile_events(qid)["api_calls"]) == 5


def test_concurrent_responses_map_to_their_rows(started_cluster):
    """With several requests in flight and responses arriving in random order, every row still gets its
    own response. The mock echoes the prompt after a random delay, so each output must equal its input.
    Four blocks of 25 rows over two threads also run several function calls at once."""
    result = instance.query(
        "SELECT countIf(answer = prompt), count() FROM "
        "(SELECT concat('row-', toString(number)) AS prompt, "
        "aiGenerate(prompt, map('credentials', 'ai_jitter')) AS answer FROM numbers_mt(100))",
        settings={
            "ai_function_max_concurrent_requests_per_thread": 10,
            "max_block_size": 25,
            "max_threads": 2,
        },
    ).strip()
    assert result == "100\t100", f"expected every row to get its own response, got (matching, total) = {result}"


MULTI_CALL_QUERY = (
    "SELECT countIf(a = pa), countIf(b = pb), count(), sum(cityHash64(pa, e)) FROM "
    "(SELECT concat('a-', toString(number)) AS pa, concat('b-', toString(number)) AS pb, "
    "aiGenerate(pa, map('credentials', 'ai_jitter')) AS a, "
    "aiGenerate(pb, map('credentials', 'ai_jitter')) AS b, "
    "aiEmbed(pa, 'test-embed-model', map('credentials', 'ai_embed')) AS e "
    "FROM numbers_mt(100))"
)
MULTI_CALL_SETTINGS = {
    "max_block_size": 25,
    "max_threads": 2,
    "ai_function_embedding_max_batch_size": 1,
}


def test_multiple_ai_calls_in_one_query(started_cluster):
    """Three AI function calls in one query share the request pool and the query's quota tracker.
    Each call's outputs stay with its own rows, the embeddings match a run with one request at a time,
    and `AIAPICalls` counts the requests of all three calls: 100 + 100 + 100 (one text per batch)."""
    serial = instance.query(
        MULTI_CALL_QUERY, settings={**MULTI_CALL_SETTINGS, "ai_function_max_concurrent_requests_per_thread": 1}
    ).split("\t")

    qid = unique_query_id("ai_multi_call")
    concurrent = instance.query(
        MULTI_CALL_QUERY,
        settings={**MULTI_CALL_SETTINGS, "ai_function_max_concurrent_requests_per_thread": 10},
        query_id=qid,
    ).split("\t")

    assert concurrent[:3] == ["100", "100", "100"], (
        f"expected each aiGenerate call to answer its own rows, got (a matching, b matching, total) = {concurrent[:3]}"
    )
    assert concurrent[3] == serial[3], "aiEmbed returned different row/embedding pairs with concurrent requests"
    assert int(get_profile_events(qid)["api_calls"]) == 300


def test_api_call_quota_is_shared_by_ai_calls_in_one_query(started_cluster):
    """`ai_function_max_api_calls_per_query` is one allowance for all AI function calls of the query,
    and stays exact with concurrent requests from three calls drawing on it at once."""
    qid = unique_query_id("ai_multi_call_quota")
    instance.query(
        MULTI_CALL_QUERY,
        settings={
            **MULTI_CALL_SETTINGS,
            "ai_function_max_concurrent_requests_per_thread": 10,
            "ai_function_max_api_calls_per_query": 50,
            "ai_function_throw_on_quota_exceeded": 0,
        },
        query_id=qid,
    )
    assert int(get_profile_events(qid)["api_calls"]) == 50


def test_kill_query_stops_issuing_requests(started_cluster):
    """`KILL QUERY` stops an AI function mid-block: no new request is sent after the kill. The 400 rows
    form one block, which at 0.5s per request would otherwise take 200s and send all 400 requests."""
    _reset_concurrency()
    qid = unique_query_id("ai_kill")
    request = instance.get_query_request(
        f"SELECT {SLOW_CHAT_CALL} FROM numbers(400) FORMAT Null",
        settings={"ai_function_max_concurrent_requests_per_thread": 1},
        query_id=qid,
    )

    wait_condition(
        _concurrency_stats, lambda stats: stats["requests"] >= 2, max_attempts=100, delay=0.1
    )
    # Polling the mock goes through `docker exec`, which can take seconds on a loaded host, so the
    # query may have sent many requests before the kill. Bound the requests by the count just before
    # the kill instead: the one in flight finishes, and few more fit into the time `KILL` takes.
    kill_started = time.monotonic()
    requests_before_kill = _concurrency_stats()["requests"]
    instance.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC")
    kill_seconds = time.monotonic() - kill_started

    assert "Query was cancelled" in request.get_error()
    requests = _concurrency_stats()["requests"]
    allowed = requests_before_kill + 2 + int(kill_seconds / 0.5)
    assert requests < 400 and requests <= allowed, (
        f"the killed query kept sending requests: {requests} of 400 were sent, "
        f"{requests_before_kill} before the kill, which took {kill_seconds:.1f}s"
    )

    instance.query("SYSTEM FLUSH LOGS")
    exception_code = instance.query(
        f"SELECT exception_code FROM system.query_log "
        f"WHERE query_id = '{qid}' AND type = 'ExceptionWhileProcessing'"
    ).strip()
    assert exception_code == "394"
    assert int(get_profile_events(qid, "ExceptionWhileProcessing")["api_calls"]) == requests


def test_max_execution_time_stops_issuing_requests(started_cluster):
    """`max_execution_time` stops an AI function mid-block like `KILL QUERY`: the 400 rows form one block
    that would take 200s at 0.5s per request, and the query fails after 2s having sent a fraction of them."""
    _reset_concurrency()
    error = instance.query_and_get_error(
        f"SELECT countIf(r != '') FROM (SELECT {SLOW_CHAT_CALL} AS r FROM numbers(400))",
        settings={"max_execution_time": 2, "ai_function_max_concurrent_requests_per_thread": 1},
    )
    assert "TIMEOUT_EXCEEDED" in error
    requests = _concurrency_stats()["requests"]
    assert requests < 40, f"the timed-out query kept sending requests: {requests} of 400 were sent"


def test_max_execution_time_break_stops_issuing_requests(started_cluster):
    """With `timeout_overflow_mode = 'break'` the query returns without an error once the time limit is
    reached, and no further requests are sent."""
    _reset_concurrency()
    instance.query(
        f"SELECT countIf(r != '') FROM (SELECT {SLOW_CHAT_CALL} AS r FROM numbers(400))",
        settings={
            "max_execution_time": 2,
            "timeout_overflow_mode": "break",
            "ai_function_max_concurrent_requests_per_thread": 1,
        },
    )
    requests = _concurrency_stats()["requests"]
    assert requests < 40, f"the query kept sending requests past the time limit: {requests} of 400 were sent"


AI_THREAD_POOL_CONFIG = "/etc/clickhouse-server/config.d/ai_thread_pool.xml"


def _set_ai_thread_pool_size(size):
    instance.replace_config(
        AI_THREAD_POOL_CONFIG,
        f"<clickhouse><ai_function_max_thread_pool_size>{size}</ai_function_max_thread_pool_size></clickhouse>",
    )
    instance.query("SYSTEM RELOAD CONFIG")


def test_cancelled_query_does_not_wait_for_other_queries_requests(started_cluster):
    """With a single pool thread, query A queues 64 requests. Query B's request queues behind them, and B
    fails on `max_execution_time` before A's requests are served. Once A is killed, its queued requests
    are not sent."""
    _set_ai_thread_pool_size(1)
    qid_a = unique_query_id("ai_backlog")
    try:
        _reset_concurrency()
        request_a = instance.get_query_request(
            f"SELECT {SLOW_CHAT_CALL} FROM numbers(400) FORMAT Null",
            settings={"ai_function_max_concurrent_requests_per_thread": 64},
            query_id=qid_a,
        )
        wait_condition(
            _concurrency_stats, lambda stats: stats["requests"] >= 1, max_attempts=100, delay=0.1
        )

        error = instance.query_and_get_error(
            f"SELECT {SLOW_CHAT_CALL} FROM numbers(1) FORMAT Null",
            settings={"max_execution_time": 1},
        )
        assert "TIMEOUT_EXCEEDED" in error
        served = _concurrency_stats()["requests"]
        assert served < 64, f"the timed-out query waited for {served} requests of the other query"

        instance.query(f"KILL QUERY WHERE query_id = '{qid_a}' SYNC")
        assert "Query was cancelled" in request_a.get_error()
        sent = _concurrency_stats()["requests"]
        wait_condition(
            lambda: instance.query(
                "SELECT value FROM system.metrics WHERE metric = 'AIRequestThreadsScheduled'"
            ).strip(),
            lambda value: value == "0",
            max_attempts=100,
            delay=0.1,
        )
        # A request that passed its cancellation check before the kill may still arrive.
        assert _concurrency_stats()["requests"] <= sent + 1
    finally:
        # Fails with `NOTHING_TO_KILL` when the query was already killed above.
        instance.query_and_get_answer_with_error(f"KILL QUERY WHERE query_id = '{qid_a}' SYNC")
        _set_ai_thread_pool_size(1000)


def test_shutdown_after_cancelling_query_with_request_in_flight(started_cluster):
    """A killed query does not wait for its request to `/v1/chat/hang`. The server shuts down right after,
    while the request is still in flight, and must drain the AI request pool before destroying the context."""
    _reset_concurrency()
    qid = unique_query_id("ai_hang")
    request = instance.get_query_request(
        "SELECT aiGenerate(toString(number), map('credentials', 'ai_hang')) FROM numbers(1) FORMAT Null",
        settings={"ai_function_max_retries": 0},
        query_id=qid,
    )
    wait_condition(
        _concurrency_stats, lambda stats: stats["requests"] >= 1, max_attempts=100, delay=0.1
    )
    instance.query(f"KILL QUERY WHERE query_id = '{qid}' SYNC")
    assert "Query was cancelled" in request.get_error()

    instance.restart_clickhouse()
    assert instance.query("SELECT aiGenerate('x', map('credentials', 'ai_slow'))").strip() != ""


# ---------------------------------------------------------------------------
# AI call result cache (`use_ai_call_result_cache`), shared by all queries of the server.
# It is disabled for the other tests by `configs/users.d/disable_ai_call_result_cache.xml`. The model
# is part of the cache key, so each test sends its requests with its own model name and does not see the
# responses that other tests left in the cache. The mock server ignores the model name.
# ---------------------------------------------------------------------------

CACHE_ON = {
    "use_ai_call_result_cache": 1,
    "max_threads": 1,
    "max_block_size": 8,
    "preferred_block_size_bytes": 0,
}


def unique_model():
    return f"result-cache-{uuid.uuid4().hex[:8]}"


def same_text_classify(rows, model, credentials="ai_mock"):
    return (
        "SELECT aiClassify(materialize('same'), ['positive', 'negative'], "
        f"map('credentials', '{credentials}', 'model', '{model}')) FROM numbers({rows})"
    )


def test_result_cache_chat_across_blocks(started_cluster):
    """Copies of one text in several blocks cost one request. The mock bills 10 input and 5 output tokens per call."""
    qid = unique_query_id("result_cache_blocks")
    result = instance.query(
        same_text_classify(8, unique_model()),
        settings={**CACHE_ON, "max_block_size": 2},
        query_id=qid,
    )
    assert result.splitlines() == ["positive"] * 8
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["cache_hits"]) == 7
    assert int(events["cache_misses"]) == 1
    assert int(events["input_tokens"]) == 10
    assert int(events["output_tokens"]) == 5
    assert int(events["rows_processed"]) == 8


def test_result_cache_is_shared_between_queries(started_cluster):
    """A later query reuses the responses of an earlier one and sends no request."""
    sql = same_text_classify(4, unique_model())
    qid_first = unique_query_id("result_cache_first")
    instance.query(sql, settings=CACHE_ON, query_id=qid_first)
    assert int(get_profile_events(qid_first)["api_calls"]) == 1

    qid_second = unique_query_id("result_cache_second")
    result = instance.query(sql, settings=CACHE_ON, query_id=qid_second)
    assert result.splitlines() == ["positive"] * 4
    events = get_profile_events(qid_second)
    assert int(events["api_calls"]) == 0
    assert int(events["cache_hits"]) == 4
    assert int(events["cache_misses"]) == 0
    assert int(events["rows_processed"]) == 4


def test_result_cache_key_covers_the_request(started_cluster):
    """Requests with different categories or models do not share responses."""
    model = unique_model()
    for prefix, sql in (
        (
            "result_cache_categories",
            f"SELECT aiClassify('same', ['positive', 'negative'], map('credentials', 'ai_mock', 'model', '{model}')), "
            f"aiClassify('same', ['yes', 'no'], map('credentials', 'ai_mock', 'model', '{model}'))",
        ),
        (
            "result_cache_models",
            f"SELECT aiClassify('same', ['positive', 'negative'], map('credentials', 'ai_mock', 'model', '{unique_model()}')), "
            f"aiClassify('same', ['positive', 'negative'], map('credentials', 'ai_mock', 'model', '{unique_model()}'))",
        ),
    ):
        qid = unique_query_id(prefix)
        instance.query(sql, settings=CACHE_ON, query_id=qid)
        events = get_profile_events(qid)
        assert int(events["api_calls"]) == 2
        assert int(events["cache_hits"]) == 0


def test_result_cache_does_not_use_api_call_quota(started_cluster):
    """A cached response does not spend an API call, so a cap of one call accepts the query.
    The same rows without the cache hit the cap."""
    sql = same_text_classify(5, unique_model())
    qid = unique_query_id("result_cache_quota")
    instance.query(sql, settings={**CACHE_ON, "ai_function_max_api_calls_per_query": 1}, query_id=qid)
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["cache_hits"]) == 4
    assert int(events["rows_processed"]) == 5

    error = instance.query_and_get_error(
        sql,
        settings={**CACHE_ON, "use_ai_call_result_cache": 0, "ai_function_max_api_calls_per_query": 1},
    )
    assert "LIMIT_EXCEEDED" in error


def test_result_cache_does_not_store_failures(started_cluster):
    """A failed request is not cached, so the same input in a later block is sent again.
    HTTP 500 is retried once, so each request spends two API calls."""
    qid = unique_query_id("result_cache_error")
    result = instance.query(
        same_text_classify(3, unique_model(), credentials="ai_error"),
        settings={
            **CACHE_ON,
            "max_block_size": 1,
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 1,
            "ai_function_retry_initial_delay_ms": 1,
        },
        query_id=qid,
    )
    assert result.splitlines() == ["", "", ""]
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 6
    assert int(events["cache_hits"]) == 0
    assert int(events["cache_misses"]) == 3
    assert int(events["rows_skipped"]) == 3


def test_result_cache_shares_failure_within_wave(started_cluster):
    """Rows of one wave with the same input share its one request. When it fails, they all get the
    default value and count as misses, not hits. HTTP 500 is retried once: two API calls."""
    qid = unique_query_id("result_cache_wave_error")
    result = instance.query(
        same_text_classify(3, unique_model(), credentials="ai_error"),
        settings={
            **CACHE_ON,
            "ai_function_throw_on_error": 0,
            "ai_function_max_retries": 1,
            "ai_function_retry_initial_delay_ms": 1,
            "ai_function_max_concurrent_requests_per_thread": 8,
        },
        query_id=qid,
    )
    assert result.splitlines() == ["", "", ""]
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 2
    assert int(events["cache_hits"]) == 0
    assert int(events["cache_misses"]) == 3
    assert int(events["rows_skipped"]) == 3


def test_result_cache_embed_preserves_order(started_cluster):
    """Repeated texts are embedded once. The mock bills one token per input character, so the
    total is the sum of the distinct strings. Row order still matches the input."""
    sql = (
        "SELECT number + 1 AS id, "
        "aiEmbed(transform(number, [0, 1, 2, 3, 4], ['alpha', 'beta', 'alpha', 'beta', 'gamma'], ''), "
        f"'{unique_model()}', map('credentials', 'ai_embed')) "
        "FROM numbers(5) ORDER BY id"
    )
    qid_off = unique_query_id("result_cache_embed_off")
    off_result = instance.query(sql, settings={**CACHE_ON, "use_ai_call_result_cache": 0}, query_id=qid_off)
    qid_on = unique_query_id("result_cache_embed_on")
    on_result = instance.query(sql, settings=CACHE_ON, query_id=qid_on)

    def rows(raw):
        parsed = []
        for line in raw.splitlines():
            row_id, vec = line.split("\t")
            parsed.append((int(row_id), parse_embedding(vec)))
        return parsed

    on_rows = rows(on_result)
    assert [row_id for row_id, _ in on_rows] == [1, 2, 3, 4, 5]
    assert on_rows == rows(off_result)

    # 'alpha' + 'beta' + 'alpha' + 'beta' + 'gamma' = 5+4+5+4+5. Distinct is 5+4+5.
    assert int(get_profile_events(qid_off)["input_tokens"]) == 23
    on_events = get_profile_events(qid_on)
    assert int(on_events["api_calls"]) == 1
    assert int(on_events["input_tokens"]) == 14
    assert int(on_events["cache_hits"]) == 2
    assert int(on_events["cache_misses"]) == 3
    assert int(on_events["rows_processed"]) == 5


def test_result_cache_embed_shares_failure_within_block(started_cluster):
    """Copies of one text in a block are embedded once. When that fails, every copy gets NULL and
    counts as a miss."""
    qid = unique_query_id("result_cache_embed_error")
    result = instance.query(
        "SELECT aiSimilarity(materialize('a'), materialize('b'), "
        f"'{unique_model()}', map('credentials', 'ai_embed_error')) FROM numbers(3)",
        settings={**CACHE_ON, "ai_function_throw_on_error": 0, "ai_function_max_retries": 0},
        query_id=qid,
    )
    assert [parse_nullable_float(line) for line in result.splitlines()] == [None] * 3
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["cache_hits"]) == 0
    assert int(events["cache_misses"]) == 6
    assert int(events["rows_skipped"]) == 3


def test_result_cache_constant_operand(started_cluster):
    """https://github.com/ClickHouse/ClickHouse/issues/130734: a constant operand is embedded once,
    not once per row. The mock bills one token per input character."""
    instance.query("TRUNCATE TABLE test_input")
    instance.query("INSERT INTO test_input VALUES ('a'), ('b'), ('c')")
    sql = (
        f"SELECT aiSimilarity(x, 'q', '{unique_model()}', map('credentials', 'ai_embed')) "
        "FROM test_input ORDER BY x"
    )

    qid_off = unique_query_id("result_cache_const_off")
    instance.query(sql, settings={**CACHE_ON, "use_ai_call_result_cache": 0}, query_id=qid_off)
    assert int(get_profile_events(qid_off)["input_tokens"]) == 6  # a, q, b, q, c, q

    qid_on = unique_query_id("result_cache_const_on")
    result = instance.query(sql, settings=CACHE_ON, query_id=qid_on)
    scores = [parse_nullable_float(line) for line in result.splitlines()]
    assert scores == [pytest.approx(expected_similarity(x, "q"), abs=1e-4) for x in ("a", "b", "c")]
    events = get_profile_events(qid_on)
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == 4  # a, q, b, c
    assert int(events["cache_hits"]) == 2
    assert int(events["cache_misses"]) == 4
    assert int(events["rows_processed"]) == 3


def test_result_cache_skips_non_zero_temperature(started_cluster):
    """A non-zero `temperature` asks the model for a new sample with every request, so such requests bypass
    the cache. `aiGenerate` uses 0.7 by default."""
    model = unique_model()
    for params, api_calls, cache_hits in (
        (f"'credentials', 'ai_mock', 'model', '{model}'", 3, 0),
        (f"'credentials', 'ai_mock', 'model', '{model}', 'temperature', '0'", 1, 2),
    ):
        qid = unique_query_id("result_cache_temperature")
        instance.query(f"SELECT aiGenerate(materialize('same'), map({params})) FROM numbers(3)", settings=CACHE_ON, query_id=qid)
        events = get_profile_events(qid)
        assert int(events["api_calls"]) == api_calls
        assert int(events["cache_hits"]) == cache_hits


def test_result_cache_is_per_user(started_cluster):
    """A user is never answered from the responses cached for the requests of another user."""
    user = f"result_cache_user_{uuid.uuid4().hex[:8]}"
    instance.query(f"CREATE USER {user} IDENTIFIED WITH plaintext_password BY 'password'")
    try:
        instance.query(f"GRANT AI FUNCTIONS ON *.* TO {user}")
        instance.query(f"GRANT NAMED COLLECTION ON ai_mock TO {user}")
        sql = f"SELECT aiClassify('same', ['positive', 'negative'], map('credentials', 'ai_mock', 'model', '{unique_model()}'))"
        other_user = {"user": user, "password": "password"}
        for prefix, credentials, api_calls in (
            ("result_cache_default_user", {}, 1),
            ("result_cache_other_user", other_user, 1),
            ("result_cache_other_user_again", other_user, 0),
        ):
            qid = unique_query_id(prefix)
            instance.query(sql, settings=CACHE_ON, query_id=qid, **credentials)
            assert int(get_profile_events(qid)["api_calls"]) == api_calls
    finally:
        instance.query(f"DROP USER IF EXISTS {user}")


def run_with_cache(sql, prefix, extra_settings=None):
    """Runs `sql` with the cache enabled and returns its AI counters."""
    qid = unique_query_id(prefix)
    instance.query(sql, settings={**CACHE_ON, **(extra_settings or {})}, query_id=qid)
    return get_profile_events(qid)


def _chat_params(model, credentials="ai_mock", **params):
    pairs = {"credentials": credentials, "model": model, "temperature": "0", **params}
    return "map(" + ", ".join(f"'{k}', '{v}'" for k, v in pairs.items()) + ")"


_EXTRACT_SCHEMA_A = '{"name": "person name"}'
_EXTRACT_SCHEMA_B = '{"name": "person name", "age": "person age"}'

# Each case is a pair of calls with the same input that differ in one part of the request. `{m}` is the model.
_RESULT_CACHE_KEY_CASES = {
    "function": (
        "aiGenerate('x', {chat})",
        "aiTranslate('x', 'French', {chat})",
    ),
    "named_collection": (
        "aiGenerate('x', {chat})",
        "aiGenerate('x', {chat_other_endpoint})",
    ),
    "api_key": (
        "aiGenerate('x', {chat})",
        "aiGenerate('x', {chat_other_key})",
    ),
    "max_tokens": (
        "aiGenerate('x', {chat_100_tokens})",
        "aiGenerate('x', {chat_200_tokens})",
    ),
    "dimensions": (
        "aiEmbed('x', '{m}', map('credentials', 'ai_embed', 'dimensions', '4'))",
        "aiEmbed('x', '{m}', map('credentials', 'ai_embed', 'dimensions', '8'))",
    ),
    "target_language": (
        "aiTranslate('x', 'French', {chat})",
        "aiTranslate('x', 'German', {chat})",
    ),
    "response_format": (
        f"aiExtract('x', '{_EXTRACT_SCHEMA_A}', {{chat}})",
        f"aiExtract('x', '{_EXTRACT_SCHEMA_B}', {{chat}})",
    ),
    "identical": (
        "aiGenerate('x', {chat_100_tokens})",
        "aiGenerate('x', {chat_100_tokens})",
    ),
}


@pytest.mark.parametrize("case", list(_RESULT_CACHE_KEY_CASES))
def test_result_cache_key_parts(started_cluster, case):
    """A wrong hit silently returns a wrong answer: requests that differ in any part of the key are each sent
    to the provider. A repeat of an identical request is a hit."""
    # The same mock, under another endpoint string.
    instance.query(
        f"CREATE NAMED COLLECTION IF NOT EXISTS ai_mock_loopback_ip AS "
        f"provider = 'openai', "
        f"endpoint = 'http://127.0.0.1:{MOCK_PORT}/v1/chat/completions', "
        f"model = 'test-model', "
        f"api_key = 'test-key'"
    )
    # The same endpoint and model as `ai_mock`, under another API key.
    instance.query(
        f"CREATE NAMED COLLECTION IF NOT EXISTS ai_mock_other_key AS "
        f"provider = 'openai', "
        f"endpoint = 'http://localhost:{MOCK_PORT}/v1/chat/completions', "
        f"model = 'test-model', "
        f"api_key = 'other-test-key'"
    )
    model = unique_model()
    substitutions = {
        "m": model,
        "chat": _chat_params(model),
        "chat_other_endpoint": _chat_params(model, credentials="ai_mock_loopback_ip"),
        "chat_other_key": _chat_params(model, credentials="ai_mock_other_key"),
        "chat_100_tokens": _chat_params(model, max_tokens=100),
        "chat_200_tokens": _chat_params(model, max_tokens=200),
    }
    first, second = _RESULT_CACHE_KEY_CASES[case]
    for name, value in substitutions.items():
        first = first.replace(f"{{{name}}}", value)
        second = second.replace(f"{{{name}}}", value)

    events = run_with_cache(f"SELECT {first}", "result_cache_key_first")
    assert (int(events["api_calls"]), int(events["cache_hits"])) == (1, 0)

    events = run_with_cache(f"SELECT {second}", "result_cache_key_second")
    if case == "identical":
        assert (int(events["api_calls"]), int(events["cache_hits"])) == (0, 1)
    else:
        assert (int(events["api_calls"]), int(events["cache_hits"]), int(events["cache_misses"])) == (1, 0, 1)


@pytest.mark.parametrize("credentials", ["ai_truncated", "ai_content_filter", "ai_refusal", "ai_tool_calls"])
def test_result_cache_does_not_store_rejected_responses(started_cluster, credentials):
    """An HTTP 200 response that is rejected (truncated, withheld by a content filter, a refusal, or a request
    to call a tool) is not cached."""
    sql = f"SELECT aiGenerate('hello', {_chat_params(unique_model(), credentials=credentials)})"
    settings = {"ai_function_throw_on_error": 0, "ai_function_max_retries": 0}
    for prefix in ("result_cache_rejected_first", "result_cache_rejected_second"):
        events = run_with_cache(sql, prefix, settings)
        assert int(events["api_calls"]) == 1
        assert int(events["cache_hits"]) == 0
        assert int(events["rows_skipped"]) == 1


def test_result_cache_shared_by_embed_and_similarity(started_cluster):
    """`aiEmbed` and `aiSimilarity` send the same request for a text, so `aiSimilarity` reuses the embedding
    `aiEmbed` received and sends only the other text. The mock bills one token per input character."""
    model = unique_model()
    events = run_with_cache(f"SELECT aiEmbed('shared', '{model}', map('credentials', 'ai_embed'))", "result_cache_embed_fill")
    assert int(events["api_calls"]) == 1

    qid = unique_query_id("result_cache_similarity")
    result = instance.query(
        f"SELECT aiSimilarity('shared', 'other', '{model}', map('credentials', 'ai_embed'))",
        settings=CACHE_ON,
        query_id=qid,
    )
    assert parse_nullable_float(result) == pytest.approx(expected_similarity("shared", "other"), abs=1e-4)
    events = get_profile_events(qid)
    assert int(events["api_calls"]) == 1
    assert int(events["input_tokens"]) == len("other")
    assert int(events["cache_hits"]) == 1
    assert int(events["cache_misses"]) == 1


def test_result_cache_does_not_use_input_token_quota(started_cluster):
    """A cached response spends no tokens, so a quota that fits only the first request accepts the query.
    The same rows without the cache hit the quota. The mock bills 10 input tokens per chat call."""
    sql = same_text_classify(5, unique_model())
    settings = {"ai_function_max_input_tokens_per_query": 10, "ai_function_max_concurrent_requests_per_thread": 1}
    events = run_with_cache(sql, "result_cache_token_quota", settings)
    assert int(events["api_calls"]) == 1
    assert int(events["cache_hits"]) == 4
    assert int(events["rows_processed"]) == 5

    error = instance.query_and_get_error(sql, settings={**CACHE_ON, **settings, "use_ai_call_result_cache": 0})
    assert "LIMIT_EXCEEDED" in error


@pytest.mark.parametrize("function", ["aiEmbed", "aiGenerate"])
def test_result_cache_mixed_block(started_cluster, function):
    """One block with a cache hit, a miss, a repeat of the miss, `NULL` and an empty string. Rows keep their order.
    `aiEmbed` sends neither `NULL` nor the empty string, a chat function sends the empty string."""
    model = unique_model()
    if function == "aiEmbed":
        call = lambda arg: f"aiEmbed({arg}, '{model}', map('credentials', 'ai_embed'))"
    else:
        call = lambda arg: f"aiGenerate({arg}, {_chat_params(model)})"

    run_with_cache(f"SELECT {call(repr('hit'))}", "result_cache_mixed_fill")

    qid = unique_query_id("result_cache_mixed")
    result = instance.query(
        f"SELECT {call('x')} FROM (SELECT arrayJoin(['hit', NULL, 'miss', '', 'miss']::Array(Nullable(String))) AS x)",
        settings={**CACHE_ON, "ai_function_max_concurrent_requests_per_thread": 8},
        query_id=qid,
    )
    lines = result.splitlines()
    events = get_profile_events(qid)
    if function == "aiEmbed":
        rows = [parse_embedding(line) for line in lines]
        expected = [mock_embedding("hit", 4), [], mock_embedding("miss", 4), [], mock_embedding("miss", 4)]
        assert rows == [pytest.approx(v, abs=1e-3) for v in expected]
        # 'hit' and the repeat of 'miss' are hits. `NULL` and '' are not sent and not counted.
        assert (int(events["api_calls"]), int(events["cache_hits"]), int(events["cache_misses"])) == (1, 2, 1)
        assert (int(events["rows_processed"]), int(events["rows_skipped"])) == (3, 0)
    else:
        assert lines == ["hit", "\\N", "miss", "", "miss"]
        # 'hit' and the repeat of 'miss' are hits, 'miss' and '' are sent.
        assert (int(events["api_calls"]), int(events["cache_hits"]), int(events["cache_misses"])) == (2, 2, 2)
        assert (int(events["rows_processed"]), int(events["rows_skipped"])) == (4, 0)


AI_RESULT_CACHE_CONFIG = "/etc/clickhouse-server/config.d/ai_call_result_cache.xml"


def _set_ai_result_cache_config(**settings):
    body = "".join(f"<{name}>{value}</{name}>" for name, value in settings.items())
    instance.replace_config(AI_RESULT_CACHE_CONFIG, f"<clickhouse>{body}</clickhouse>")
    instance.query("SYSTEM RELOAD CONFIG")


def test_result_cache_clear_ttl_and_evictions(started_cluster):
    """`SYSTEM CLEAR AI CALL RESULT CACHE` drops the cached responses. A response older than
    `ai_call_result_cache_ttl` is sent again and counts as an eviction, as does a response dropped
    because the cache is full."""
    try:
        sql = same_text_classify(1, unique_model())
        assert int(run_with_cache(sql, "result_cache_clear_fill")["api_calls"]) == 1
        assert int(run_with_cache(sql, "result_cache_clear_hit")["cache_hits"]) == 1
        instance.query("SYSTEM CLEAR AI CALL RESULT CACHE")
        events = run_with_cache(sql, "result_cache_clear_after")
        assert (int(events["api_calls"]), int(events["cache_hits"])) == (1, 0)

        _set_ai_result_cache_config(ai_call_result_cache_ttl=1)
        sql = same_text_classify(1, unique_model())
        assert int(run_with_cache(sql, "result_cache_ttl_fill")["api_calls"]) == 1
        events = wait_condition(
            lambda: run_with_cache(sql, "result_cache_ttl"),
            lambda e: int(e["cache_hits"]) == 0,
            max_attempts=60,
            delay=0.5,
        )
        assert (int(events["api_calls"]), int(events["cache_misses"]), int(events["evictions"])) == (1, 1, 1)

        # Each response of about 3 KB, so the second one does not fit next to the first.
        _set_ai_result_cache_config(ai_call_result_cache_size=4096, ai_call_result_cache_ttl=0)
        # Small responses of earlier queries can still fit, and would be evicted too.
        instance.query("SYSTEM CLEAR AI CALL RESULT CACHE")
        model = unique_model()
        first = f"SELECT aiGenerate(repeat('a', 3000), {_chat_params(model)}) FORMAT Null"
        second = f"SELECT aiGenerate(repeat('b', 3000), {_chat_params(model)}) FORMAT Null"
        assert int(run_with_cache(first, "result_cache_evict_first")["evictions"]) == 0
        events = run_with_cache(second, "result_cache_evict_second")
        assert (int(events["api_calls"]), int(events["evictions"])) == (1, 1)
        assert int(run_with_cache(first, "result_cache_evict_again")["api_calls"]) == 1
    finally:
        instance.exec_in_container(["rm", "-f", AI_RESULT_CACHE_CONFIG])
        instance.query("SYSTEM RELOAD CONFIG")
