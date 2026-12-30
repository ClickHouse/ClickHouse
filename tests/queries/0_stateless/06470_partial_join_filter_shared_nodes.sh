#!/usr/bin/env bash
# A filter that reads both sides of a JOIN through a chain of expressions that reuse a subexpression
# (`concat(x, x, x, x)` over nested subqueries) is one DAG with shared nodes.
# Extracting the part of it that one side of the JOIN can compute must visit each node once, not every path:
# there are 4^LEVELS paths here, so the queries do not finish otherwise.
# The queries are built here and not kept in a .sql file, because the AST fuzzer takes its seeds only from
# .sql files and its mutations of such a chain produce expressions of exponential size.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LEVELS=24

chain() {
    local projection=$1 query
    query="SELECT l.s AS x, r.k AS y FROM (SELECT number AS k, toString(number) AS s FROM numbers(10)) AS l"
    query="$query INNER JOIN (SELECT number AS k FROM numbers(10)) AS r ON l.k = r.k"
    for _ in $(seq 1 $LEVELS); do
        query="SELECT $projection AS x, y FROM ($query)"
    done
    echo "$query"
}

# JIT compilation names an expression by its full text, which grows exponentially here.
settings="SETTINGS enable_analyzer = 1, use_join_disjunctions_push_down = 1, enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, compile_expressions = 0"

plain="substring(concat(x, x, x, x), 1, 4)"
# The lambda makes the check that every function is deterministic walk the body of the lambda for each visit of the node.
with_lambda="substring(concat(x, x, arrayStringConcat(arrayMap(c -> upper(lower(c)), [x, x]))), 1, 4)"

for projection in "$plain" "$with_lambda"; do
    # A filter in WHERE above the JOIN.
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ($(chain "$projection")) WHERE length(x) > y $settings"
    # A runtime filter of the JOIN above, moved down to the JOIN at the bottom of the chain.
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ($(chain "$projection")) AS a INNER JOIN (SELECT number AS k, repeat(toString(number), 4) AS s FROM numbers(10)) AS b ON tuple(a.x, a.y) = tuple(b.s, b.k) $settings"
done
