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
# and its message tells how many rows were hashed. If the whole chunk were hashed first, the executor
# would report a plain "Query was cancelled" after `consume` returns, so the row count shows that the
# loop was left in the middle of the chunk.
trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT hash_output_format_cancel_mid_loop"' EXIT
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT hash_output_format_cancel_mid_loop"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${QUERY}" | grep -o -E 'Query was cancelled[^.]*|QUERY_WAS_CANCELLED'

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT hash_output_format_cancel_mid_loop"

# The failpoint fired once, so the same query completes again.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${QUERY}" | grep -c -x -E '[0-9a-f]{32}'
