#!/usr/bin/env bash

# The query cache must not serve a result computed at another query processing stage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

tag="${CLICKHOUSE_DATABASE}"
settings="use_query_cache = 1, enable_parallel_replicas = 0"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_query_cache_stage"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_query_cache_stage (id UInt64) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_query_cache_stage SELECT number FROM numbers(10)"

echo "-- with_mergeable_state, then complete"
query="SELECT sum(id) FROM t_query_cache_stage SETTINGS ${settings}, query_cache_tag = '${tag}_intermediate_first'"
${CLICKHOUSE_CLIENT} --stage with_mergeable_state --query "${query}" > /dev/null
${CLICKHOUSE_CLIENT} --query "${query}"

echo "-- complete, then with_mergeable_state (number of final results)"
query="SELECT sum(id) FROM t_query_cache_stage SETTINGS ${settings}, query_cache_tag = '${tag}_complete_first'"
${CLICKHOUSE_CLIENT} --query "${query}"
${CLICKHOUSE_CLIENT} --stage with_mergeable_state --query "${query}" | grep -c '^45$'

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE TAG '${tag}_intermediate_first'"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE TAG '${tag}_complete_first'"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_query_cache_stage"
