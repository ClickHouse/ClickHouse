#!/usr/bin/env bash
# The analyzer and the planner hash expressions to find the equal ones. If the hash of a column includes
# its column source, then every hash of a column of a subquery walks the whole subquery, and the analysis
# of a query takes the time proportional to the number of the expressions multiplied by the size of the subquery:
# https://github.com/ClickHouse/ClickHouse/issues/126678, https://github.com/ClickHouse/ClickHouse/issues/128511
#
# The queries below read from a subquery of about 4000 nodes, or from 16 levels of nested subqueries.
# Each of them hashes less than two thousand nodes if the column sources are not hashed, and from 40 thousand
# to more than two million nodes otherwise. The profile event `QueryTreeHashedNodes` counts the hashed nodes.
#
# The subqueries are large because of one function with many arguments, and not because of many functions:
# the test must be fast under the thread fuzzer, where the time of the analysis is the time of the resolution of functions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

columns=16

# many_arguments <count>: `number, number, ..., number`
function many_arguments()
{
    local out
    out=$(printf 'number, %.0s' $(seq 1 "$1"))
    echo "${out%, }"
}

wide="SELECT "
for ((i = 0; i < columns; i++)); do
    wide+="number + $i AS c$i, "
done
wide+="number AS y FROM numbers(10) WHERE NOT ignore($(many_arguments 1000))"

# list <prefix> <function>: the columns of the wide subquery, with a prefix, inside a function.
function list()
{
    local out="" i
    for ((i = 0; i < columns; i++)); do
        out+="${out:+, }${2:+$2(}$1c$i${2:+)}"
    done
    echo "$out"
}

# repeat <separator> <template>: the template for every column, `@` is the number of the column.
function repeat()
{
    local out="" i
    for ((i = 0; i < columns; i++)); do
        out+="${out:+$1}${2//@/$i}"
    done
    echo "$out"
}

all=$(list)

# 4 grouping sets of 8 columns, shifted by 4, so that every column is in some set.
sets=""
for ((s = 0; s < 4; s++)); do
    keys=""
    for ((k = 0; k < 8; k++)); do
        keys+="${keys:+, }c$(((s * 4 + k) % columns))"
    done
    sets+="${sets:+, }($keys)"
done
sets="GROUPING SETS ($sets)"

# stacked <the innermost query> <template of a level>: 16 levels of nested subqueries;
# `PREV` is the number of the column of the previous level, `NEXT` is the number of the column of the level.
function stacked()
{
    local query="$1" level i
    for ((i = 1; i <= 16; i++)); do
        level="${2//PREV/$((i - 1))}"
        level="${level//NEXT/$i}"
        query="${level%%SUBQUERY*}${query}${level#*SUBQUERY}"
    done
    echo "$query"
}

# A column that every level passes to the next one: the subquery of every level is large.
payload="tuple($(many_arguments 500))"

queries=""

# add <name> <query> [settings]
# The queries are analyzed and planned, and not executed: the expressions are hashed during the analysis and the planning.
# `EXPLAIN ESTIMATE` does it and prints nothing for a query that does not read from `MergeTree` tables.
function add()
{
    queries+="EXPLAIN ESTIMATE $2 FORMAT Null SETTINGS enable_analyzer = 1, log_comment = 'hashed_nodes_$1'${3:+, $3};
"
}

# `LogicalExpressionOptimizerPass`
add or_chain_to_in "SELECT sum(y) FROM ($wide) WHERE $(repeat ' AND ' '(c@ = 1 OR c@ = 2 OR c@ = 3)')" \
    "optimize_min_equality_disjunction_chain_length = 3"
add and_chain_to_not_in "SELECT sum(y) FROM ($wide) WHERE $(repeat ' AND ' 'c@ != 1 AND c@ != 2 AND c@ != 3')" \
    "optimize_min_inequality_conjunction_chain_length = 3"
add redundant_comparisons "SELECT sum(y) FROM ($wide) WHERE $(repeat ' AND ' 'c@ > 1 AND c@ < 1000000 AND c@ >= 2')" \
    "optimize_redundant_comparisons = 1"
chain=""
for ((i = 0; i + 1 < columns; i++)); do
    chain+="c$i < c$((i + 1)) AND "
done
add compare_chain "SELECT sum(y) FROM ($wide) WHERE ${chain}c$((columns - 1)) < 100000" \
    "optimize_and_compare_chain = 1"
add common_expressions "SELECT sum(y) FROM ($wide) WHERE $(repeat ' OR ' '(c0 = 1 AND c1 = 2 AND c2 = 3 AND c@ = 5)')" \
    "optimize_extract_common_expressions = 1"
add simple_filter "SELECT sum(y) FROM ($wide) WHERE $(repeat ' AND ' 'c@ = @')"
add having "SELECT $all FROM ($wide) GROUP BY $all HAVING $(repeat ' AND ' '(c@ = 1 OR c@ = 2 OR c@ = 3)')" \
    "optimize_min_equality_disjunction_chain_length = 3"
add join_on "SELECT count() FROM ($wide) AS l INNER JOIN ($wide) AS r ON $(repeat ' AND ' 'l.c@ = r.c@')"

# `ConvertOrLikeChainPass`
add or_like_chain "SELECT sum(y) FROM ($wide) WHERE $(repeat ' OR ' "toString(c@) LIKE '%a%' OR toString(c@) LIKE '%b%' OR toString(c@) LIKE '%c%'")" \
    "optimize_or_like_chain = 1, optimize_or_like_chain_min_substrings = 2"

# `FuseFunctionsPass`
add fuse_functions "SELECT $(repeat ', ' 'sum(c@), count(c@), avg(c@)') FROM ($wide)" \
    "optimize_syntax_fuse_functions = 1"

# `TruncateOrderByAfterGroupByKeysPass`
add truncate_order_by "SELECT $all, sum(y) FROM ($wide) GROUP BY $all ORDER BY $all, sum(y)" \
    "optimize_truncate_order_by_after_group_by_keys = 1"

# `UniqToCountPass`
add uniq_to_count "SELECT uniq($all) FROM (SELECT DISTINCT $all FROM ($wide))" \
    "optimize_uniq_to_count = 1"

# The check of the keys of GROUPING SETS before folding `if` with a constant condition.
add grouping_sets_use_nulls "SELECT $all, sum(y) FROM ($wide) GROUP BY $sets" \
    "group_by_use_nulls = 1"

# The validation of `arrayJoin` in INTERPOLATE.
add interpolate "SELECT $all, y FROM ($wide) ORDER BY y WITH FILL INTERPOLATE (c0 AS c0 + 1)"

# The set of the correlated columns of a query.
add correlated_columns "SELECT c0 FROM ($wide) AS o WHERE EXISTS (SELECT 1 FROM numbers(10) AS t WHERE t.number = $(repeat ' + ' 'o.c@'))" \
    "allow_correlated_subqueries = 1"

# The passes that process the keys of GROUP BY, ORDER BY, LIMIT BY and JOIN.
add grouping_function "SELECT grouping(c0), grouping(c1, c2), sum(y) FROM ($wide) GROUP BY $sets"
add aggregate_of_key "SELECT $(list '' min), sum(y) FROM ($wide) GROUP BY $sets"
add redundant_order_by "SELECT $all FROM ($wide) ORDER BY $(repeat ', ' 'c@, toString(c@)')"
add duplicate_order_by "SELECT $all FROM ($wide) ORDER BY $all, c0 LIMIT 1 BY $all, c0"
add limit_by_injective "SELECT $all, sum(y) FROM ($wide) GROUP BY $all LIMIT 1 BY $(list '' toString)"
add join_use_nulls "SELECT $(list 'r.') FROM (SELECT number AS k FROM numbers(10)) AS l LEFT JOIN ($wide) AS r ON l.k = r.y" \
    "join_use_nulls = 1"

# Nested subqueries: every level uses the column of the previous level.
add stacked_filters "$(stacked "SELECT number AS c0, $payload AS h FROM numbers(10)" \
    'SELECT cPREV + 1 AS cNEXT, h FROM (SUBQUERY) WHERE cPREV != 100 AND cPREV != 101 AND (cPREV = 1 OR cPREV = 2 OR cPREV = 3 OR cPREV > 5)')"
add stacked_aggregates "$(stacked "SELECT number AS c0, number AS v0, $payload AS h FROM numbers(10)" \
    'SELECT cPREV + 1 AS cNEXT, sum(vPREV) + count(vPREV) + avg(vPREV) AS vNEXT, any(h) AS h FROM (SUBQUERY) GROUP BY cPREV')" \
    "optimize_syntax_fuse_functions = 1"
add stacked_order_by "$(stacked "SELECT number AS c0, $payload AS h FROM numbers(10)" \
    'SELECT cPREV + 1 AS cNEXT, any(h) AS h FROM (SUBQUERY) GROUP BY cPREV ORDER BY cPREV, count()')"

$CLICKHOUSE_CLIENT <<< "$queries"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;

    SELECT
        replaceOne(log_comment, 'hashed_nodes_', '') AS query,
        max(ProfileEvents['QueryTreeHashedNodes']) > 0 AS hashed,
        max(ProfileEvents['QueryTreeHashedNodes']) < 10000 AS bounded
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'QueryFinish' AND startsWith(log_comment, 'hashed_nodes_')
    GROUP BY log_comment
    ORDER BY log_comment"
