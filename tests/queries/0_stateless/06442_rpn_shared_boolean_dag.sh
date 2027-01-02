#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each level adds just two logical nodes but doubles the number of paths to the leaves.
query='SELECT l.k % 2 = 0 AS x0, r.k % 3 = 0 AS y0 FROM (SELECT number AS k FROM numbers(10)) AS l INNER JOIN (SELECT number AS k FROM numbers(10)) AS r ON l.k = r.k'
for level in {1..18}; do
    prev=$((level - 1))
    query="SELECT x${prev} AND y${prev} AS x${level}, x${prev} OR y${prev} AS y${level} FROM ($query)"
done

$CLICKHOUSE_CLIENT --query "
    SELECT count() FROM ($query) WHERE x18
    SETTINGS compile_expressions = 0, enable_join_runtime_filters = 0, use_join_disjunctions_push_down = 0,
             query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, max_threads = 2, max_memory_usage = 450000000"
