#!/usr/bin/env bash
# A filter over a chain of `x + x` aliases above a `LEFT JOIN` is merged into the join graph
# (`query_plan_merge_filters_into_join`) and becomes a filter after a join.
# Building that join must visit each node of the filter once, not every path.
# The query is built here and not kept in a .sql file, because the AST fuzzer takes its seeds only from
# .sql files and its mutations of this chain run into issue #123724 (names that grow exponentially).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LEVELS=6
STEPS=6

projection() {
    local seed=$1 level=$2 p
    p="$seed + $seed AS a${level}_1"
    for j in $(seq 2 $STEPS); do
        p="$p, a${level}_$((j - 1)) + a${level}_$((j - 1)) AS a${level}_$j"
    done
    echo "$p"
}

chain() {
    local query
    query="SELECT $(projection 'r.val' 1) FROM (SELECT number AS id FROM numbers(2)) AS l"
    query="$query LEFT JOIN (SELECT number AS id, number - 1 AS val FROM numbers(1, 1)) AS r ON l.id = r.id"
    for i in $(seq 2 $LEVELS); do
        query="SELECT $(projection "a$((i - 1))_$STEPS" "$i") FROM ($query)"
    done
    echo "$query"
}

# Random row counts give every relation a row count, so the `LEFT JOIN` is reordered together with the join above it.
# JIT compilation names an expression by its full text, which grows exponentially here (issue #123724),
# and so does planning with `join_use_nulls = 1`.
settings="SETTINGS join_use_nulls = 0, compile_expressions = 0, ast_fuzzer_runs = 0, query_plan_merge_filters_into_join = 1"
settings="$settings, query_plan_optimize_join_order_limit = 10"

for seed in 1 2 3; do
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ($(chain)) AS g INNER JOIN (SELECT 0 AS val) AS k ON g.a${LEVELS}_${STEPS} >= k.val
        $settings, query_plan_optimize_join_order_randomize = $seed"
done
