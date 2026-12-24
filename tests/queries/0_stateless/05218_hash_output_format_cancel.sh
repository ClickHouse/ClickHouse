#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the failpoint is server-wide and fires once, in the first query that reaches it,
# so the test runs alone, and tests that run alone are kept out of the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse client` applies `FORMAT Hash` on its own side, so the query goes over HTTP,
# where the server runs the `HashOutputFormat` processor.
# `max_block_size` equal to the row count clamps `numbers` to one stream, so the whole
# result arrives as one chunk of 10 rows.
QUERY="SELECT number, toString(number) FROM numbers(10) FORMAT Hash SETTINGS max_block_size = 10"

# Without the failpoint the query returns the hash.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${QUERY}" | grep -c -x -E '[0-9a-f]{32}'

# The failpoint cancels the query at the sixth row of the chunk, the same way `KILL QUERY` does.
# The cancellation check inside the row loop of `HashOutputFormat::consume` throws at the next row,
# and the message tells how many rows were hashed. If the whole chunk were hashed first, the executor
# would report a plain "Query was cancelled" after `consume` returns, so the row count shows that the
# loop was left in the middle of the chunk.
trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT hash_output_format_cancel_mid_loop"' EXIT
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT hash_output_format_cancel_mid_loop"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${QUERY}" | grep -o -E 'Query was cancelled(: after hashing [0-9]+ of [0-9]+ rows of a block)?|QUERY_WAS_CANCELLED'

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT hash_output_format_cancel_mid_loop"

# The failpoint fired once, so the same query completes again.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${QUERY}" | grep -c -x -E '[0-9a-f]{32}'

# The executor cancels the processors also when it stops the query by itself because of the time limit,
# and then the format must not turn it into `QUERY_WAS_CANCELLED`.
# The first subquery gives one chunk that is cheap to calculate and takes long to hash. The second one ends
# while that chunk is being hashed, and this is when the time limit is noticed.
SLOW_QUERY="SELECT arrayWithConstant(1000000, NULL) AS a FROM numbers(100)
UNION ALL
SELECT arrayWithConstant(toUInt64(sleep(0.25)), NULL) AS a
FORMAT Hash
SETTINGS max_execution_time = 0.15, max_threads = 4, max_block_size = 100, use_concurrency_control = 0"

# With `timeout_overflow_mode = 'break'` the partial result is returned as a success.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${SLOW_QUERY}, timeout_overflow_mode = 'break'" | grep -c -x -E '[0-9a-f]{32}'

# With `timeout_overflow_mode = 'throw'` the error is about the time limit.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${SLOW_QUERY}, timeout_overflow_mode = 'throw'" | grep -o -E 'TIMEOUT_EXCEEDED|QUERY_WAS_CANCELLED'
