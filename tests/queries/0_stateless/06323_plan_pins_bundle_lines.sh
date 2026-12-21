#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The pins of a plan that is changed step by step: `_internal_join_order` takes the bundle lines of
# `EXPLAIN cascades_choices = 3`, a PREWHERE order keeps its runtime filters when the join that builds them changes, and
# a PREWHERE order that splits or reorders the conditions on the same columns is refused.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pins_fact (k UInt32, a UInt32, b String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
    CREATE TABLE pins_dim (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
    CREATE TABLE pins_other (v UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
    INSERT INTO pins_fact SELECT number % 1000, number % 10, toString(number) FROM numbers(10000);
    INSERT INTO pins_dim SELECT number, number % 10 FROM numbers(100);
    INSERT INTO pins_other SELECT number FROM numbers(5);
"

EXPORT_SETTINGS="--enable_cascades_optimizer=1 --make_distributed_plan=1 --distributed_plan_execute_locally=1
    --distributed_plan_fallback_to_local_execution=0 --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0
    --max_rows_to_group_by=0 --param__internal_cascades_cluster_node_count=3 --query_plan_optimize_join_order_limit=10"
PREWHERE_SETTINGS="--optimize_move_to_prewhere=1 --move_all_conditions_to_prewhere=1 --allow_reorder_prewhere_conditions=1
    --enable_join_runtime_filters=1 --join_runtime_filter_min_probe_rows=0 --query_plan_join_swap_table=false"

# The `Join` lines of the plan of the query `$1`.
function join_lines()
{
    # shellcheck disable=SC2086
    # The pin does not fix the sides of a join; without a swap, they are as in the order.
    $CLICKHOUSE_CLIENT $EXPORT_SETTINGS --query_plan_optimize_join_order_randomize=0 --query_plan_join_swap_table=false "${@:2}" \
        -q "EXPLAIN $1" | grep -o 'Join: .*' | sed 's/\[[^]]*\]//g'
}

echo "a join order from a bundle line:"
JOIN_QUERY="SELECT count() FROM pins_fact JOIN pins_dim ON pins_fact.k = pins_dim.k JOIN pins_other ON pins_dim.v = pins_other.v"
LINE='{"join_orders": ["(pins_fact ⋈ pins_dim) ⋈ pins_other"]}'
join_lines "$JOIN_QUERY" --param__internal_join_order="$LINE"
LINE='{"join_orders": ["pins_fact ⋈ (pins_dim ⋈ pins_other)"]}'
join_lines "$JOIN_QUERY" --param__internal_join_order="$LINE"

echo "a join order that starts with a subquery without an alias:"
SUBQUERY_QUERY="SELECT count() FROM pins_fact JOIN (SELECT k, v FROM pins_dim GROUP BY k, v) USING (k) JOIN pins_other USING (v)"
join_lines "$SUBQUERY_QUERY" --param__internal_join_order="{pins_dim} ⋈ pins_fact ⋈ pins_other"
join_lines "$SUBQUERY_QUERY" --param__internal_join_order="{pins_dim} ⋈ pins_other ⋈ pins_fact"

# The PREWHERE orders of the bundle of the query `$1`, one JSON array.
function exported_orders()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $EXPORT_SETTINGS $PREWHERE_SETTINGS --format TSVRaw "${@:2}" -q "EXPLAIN cascades_choices = 3 $1" | grep '^{' \
        | $CLICKHOUSE_LOCAL --input-format LineAsString --structure 'line String' \
            -q "SELECT arrayStringConcat(groupArray(JSONExtractRaw(line, 'prewhere_orders')), '') FROM table"
}

# The orders of `$1` for `pins_fact`, with the conditions reversed and the ids of the runtime filters replaced: the ids of
# another join that builds the filter.
function reversed_with_other_ids()
{
    $CLICKHOUSE_LOCAL --param_orders="$1" -q "
        SELECT toJSONString(arrayMap(o -> CAST((o.1, arrayReverse(arrayMap(c -> replaceRegexpAll(c, '_runtime_filter_[0-9]+', '_runtime_filter_1'), o.2))),
            'Tuple(table String, prewhere Array(String))'),
            arrayFilter(o -> o.1 LIKE '%.pins_fact', JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))'))))" --format TSVRaw
}

# The conditions of the order of `pins_fact` in `$1`, without the ids of the runtime filters; with `$2`, the function of them.
function fact_conditions()
{
    $CLICKHOUSE_LOCAL --param_orders="$1" -q "
        SELECT ${2:-identity}(arrayMap(c -> replaceRegexpAll(c, '_runtime_filter_[0-9]+', '_runtime_filter_'), o.2))
        FROM (SELECT arrayJoin(JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))')) AS o)
        WHERE o.1 LIKE '%.pins_fact'"
}

echo "a PREWHERE order with a runtime filter of another join:"
RF_QUERY="SELECT count() FROM pins_fact JOIN pins_dim ON pins_fact.k = pins_dim.k WHERE pins_fact.b LIKE '%7%' AND pins_dim.v = 3"
ORDERS=$(exported_orders "$RF_QUERY")
fact_conditions "$ORDERS" | grep -c '__applyFilter'
PINNED=$(reversed_with_other_ids "$ORDERS")
[ "$(fact_conditions "$(exported_orders "$RF_QUERY" --param__internal_prewhere_order="$PINNED")")" == "$(fact_conditions "$PINNED")" ] \
    && echo "the export with the reversed order pinned has the reversed order" || echo "the pin is not applied"

echo "two reads of a table with runtime filters on the same column, from different joins:"
TWO_READS_QUERY="SELECT count() FROM pins_fact AS f1 JOIN pins_dim AS d1 ON f1.k = d1.k WHERE f1.b LIKE '%7%' AND d1.v = 3
    UNION ALL SELECT count() FROM pins_fact AS f2 JOIN pins_other AS o ON f2.k = o.v WHERE f2.b LIKE '%7%'"
TWO_READS_ORDERS=$(exported_orders "$TWO_READS_QUERY")
# The order of the first read reversed, the order of the second read as it is: the runtime filters tell the reads apart.
TWO_READS_PINNED=$($CLICKHOUSE_LOCAL --param_orders="$TWO_READS_ORDERS" -q "
    SELECT toJSONString(arrayMap((o, i) -> CAST((o.1, if(i = 1, arrayReverse(o.2), o.2)), 'Tuple(table String, prewhere Array(String))'),
        orders, arrayEnumerate(orders)))
    FROM (SELECT arrayFilter(o -> o.1 LIKE '%.pins_fact', JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))')) AS orders)" --format TSVRaw)
fact_conditions "$TWO_READS_PINNED" length
[ "$(fact_conditions "$(exported_orders "$TWO_READS_QUERY" --param__internal_prewhere_order="$TWO_READS_PINNED")" | sort)" \
    == "$(fact_conditions "$TWO_READS_PINNED" | sort)" ] && echo "each read has its own order" || echo "the orders are not applied"

echo "a PREWHERE order that reorders the conditions on the same columns:"
GROUP_QUERY="SELECT count() FROM pins_fact WHERE a > 1 AND a < 8 AND b LIKE '%7%'"
GROUP_ORDERS=$(exported_orders "$GROUP_QUERY")
# The optimizer chooses the order by the settings, so the test prints only the number of conditions; the reversed order
# swaps the two conditions on `a` in any of them.
fact_conditions "$GROUP_ORDERS" length
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $PREWHERE_SETTINGS -q "$GROUP_QUERY" --param__internal_prewhere_order="$(reversed_with_other_ids "$GROUP_ORDERS")" 2>&1 \
    | grep -q "Code: 36.*one step of PREWHERE" && echo "refused: the conditions on the same columns are one step of PREWHERE"

echo "a bundle imported after the table is created again with the same definition:"
BUNDLE_QUERY="SELECT v, count() FROM pins_dim GROUP BY v"
# shellcheck disable=SC2086
BUNDLE=$($CLICKHOUSE_CLIENT $EXPORT_SETTINGS --format TSVRaw -q "EXPLAIN cascades_choices = 3 $BUNDLE_QUERY" | grep '^{')
$CLICKHOUSE_CLIENT -q "
    DROP TABLE pins_dim SYNC;
    CREATE TABLE pins_dim (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
    INSERT INTO pins_dim SELECT number, number % 10 FROM numbers(100);
"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $EXPORT_SETTINGS --format TSVRaw --param__internal_cascades_statistics="$BUNDLE" \
    -q "EXPLAIN cascades_choices = 3 $BUNDLE_QUERY" | grep '^{' \
    | $CLICKHOUSE_LOCAL --input-format LineAsString --structure 'line String' \
        -q "SELECT max(arrayExists(g -> JSONExtractBool(g, 'imported'), JSONExtractArrayRaw(line, 'groups'))) FROM table"

echo "a join order with too deep nesting:"
DEEP=$(printf '(%.0s' $(seq 1 2000))pins_fact$(printf ')%.0s' $(seq 1 2000))
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $EXPORT_SETTINGS -q "$JOIN_QUERY" --param__internal_join_order="$DEEP" 2>&1 \
    | grep -q "Code: 36.*more than 1000 nested parentheses" && echo "refused: more than 1000 nested parentheses"

$CLICKHOUSE_CLIENT -q "DROP TABLE pins_fact; DROP TABLE pins_dim; DROP TABLE pins_other;"
