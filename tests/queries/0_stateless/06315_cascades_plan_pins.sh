#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXPLAIN cascades_choices = 1` prints the choices of the Cascades plan: for each key (a group and its required
# properties) a label `D<n>`, the chosen alternative and the other alternatives. The parameter
# `_internal_cascades_choose` replaces the choice of a key with another alternative. The digest and the labels
# depend on the memo, so the test reads them from the report; it prints only the plan shapes and the results.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pins_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE pins_fact2 (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE pins_dim (k UInt64, name String) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    INSERT INTO pins_fact SELECT number % 1000, number FROM numbers(20000);
    INSERT INTO pins_fact2 SELECT number % 1000, number * 3 FROM numbers(20000);
    INSERT INTO pins_dim SELECT number, toString(number) FROM numbers(1000);
"

# The size hints make the plans distributed and the choices clear; the settings keep the plan distributed.
SETTINGS="
    SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1;
    SET distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
    SET max_rows_to_group_by = 0, use_query_cache = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
    SET param__internal_cascades_cluster_node_count = 3;
    SET param__internal_join_table_stat_hints = '{\"pins_fact\": {\"cardinality\": 100000000, \"avg_row_bytes\": 16, \"distinct_keys\": {\"k\": 100000000}},
        \"pins_fact2\": {\"cardinality\": 100000000, \"avg_row_bytes\": 16, \"distinct_keys\": {\"k\": 100000000}},
        \"pins_dim\": {\"cardinality\": 1000, \"avg_row_bytes\": 12}}';
"

function run()
{
    $CLICKHOUSE_CLIENT -q "$SETTINGS ${PINS:-} $1"
}

function report()
{
    run "EXPLAIN cascades_choices = 1 $1"
}

# The label of the key whose chosen alternative matches the pattern (the line after the key's header).
function label_of_chosen()
{
    awk -v pattern="$2" '/^ *D[0-9]+  group/ { label = $1; next } label != "" && $0 ~ pattern { print label; exit } { label = "" }' <<< "$1"
}

function digest_of()
{
    head -n1 <<< "$1" | awk '{ print $2 }'
}

function pins()
{
    echo "SET param__internal_cascades_choose = '{\"version\": 1, \"digest\": \"$1\", \"pins\": {$2}}';"
}

# Prints the join and aggregation strategies and the exchanges of the plan, in the order of the plan.
function plan_shape()
{
    run "EXPLAIN $1" | grep -o -E "JoinLogical \([A-Za-z ]*HashJoin|GatherExchange|ShuffleExchange|BroadcastExchange|MergingAggregated|Aggregating" | uniq
}

function same_result()
{
    local expected actual
    expected=$($CLICKHOUSE_CLIENT -q "$1 SETTINGS make_distributed_plan = 0" | sort)
    actual=$(run "$1" | sort)
    [ "$expected" == "$actual" ] && echo "same result" || echo "different result"
}

# `ORDER BY ... LIMIT` keeps the join plans distributed: gathering the whole estimated join result would cost more.
JOIN_SMALL="SELECT d.name, sum(f.v) AS s FROM pins_fact f JOIN pins_dim d ON f.k = d.k GROUP BY d.name ORDER BY d.name LIMIT 5"
# Without an aggregation above it the join may deliver any distribution, so both join strategies are alternatives.
JOIN_LARGE="SELECT f.k, f.v, g.w FROM pins_fact f JOIN pins_fact2 g ON f.k = g.k ORDER BY f.v, g.w LIMIT 5"
AGGREGATION="SELECT k, sum(v) FROM pins_fact GROUP BY k"

echo "-- 1. a broadcast join pinned to a shuffle join"
REPORT=$(report "$JOIN_SMALL")
LABEL=$(label_of_chosen "$REPORT" "^ *Broadcast HashJoin")
echo "chosen: $(plan_shape "$JOIN_SMALL" | grep JoinLogical)"
PINS=$(pins "$(digest_of "$REPORT")" "\"$LABEL\": \"Shuffle HashJoin\"")
echo "pinned: $(plan_shape "$JOIN_SMALL" | grep JoinLogical)"
report "$JOIN_SMALL" | grep -c -E "^pins: 1 applied|\[pinned\]"
same_result "$JOIN_SMALL"
PINS=""

echo "-- 2. a shuffle join pinned to a broadcast join"
REPORT=$(report "$JOIN_LARGE")
LABEL=$(label_of_chosen "$REPORT" "^ *Shuffle HashJoin")
echo "chosen: $(plan_shape "$JOIN_LARGE" | grep JoinLogical)"
PINS=$(pins "$(digest_of "$REPORT")" "\"$LABEL\": \"Broadcast HashJoin\"")
echo "pinned: $(plan_shape "$JOIN_LARGE" | grep JoinLogical)"
same_result "$JOIN_LARGE"
PINS=""

echo "-- 3. an aggregation on one node pinned to a distributed aggregation"
REPORT=$(report "$AGGREGATION")
LABEL=$(label_of_chosen "$REPORT" "^ *Expression")
echo "chosen:"
plan_shape "$AGGREGATION"
PINS=$(pins "$(digest_of "$REPORT")" "\"$LABEL\": \"GatherExchange\"")
echo "pinned:"
plan_shape "$AGGREGATION"
same_result "$AGGREGATION"
PINS=""

echo "-- 4. errors"
REPORT=$(report "$JOIN_SMALL")
DIGEST=$(digest_of "$REPORT")
LABEL=$(label_of_chosen "$REPORT" "^ *Broadcast HashJoin")
function error_of()
{
    PINS=$(pins "$1" "$2")
    run "EXPLAIN cascades_choices = 1 $JOIN_SMALL" 2>&1 | grep -o -E "is not a label of this memo|has no alternative 'No such join'|its alternatives are: [^.]*Shuffle HashJoin|was not used|^pins: not applied" | sort -u
    PINS=""
}
error_of "$DIGEST" "\"D100000\": 1"
error_of "$DIGEST" "\"$LABEL\": \"No such join\""
# The key of the shuffle join's input is reached only when the join is pinned to the shuffle join.
SHUFFLE_INPUT=$(awk -v label="$LABEL" '$1 == label { found = 1; next } found && /Shuffle HashJoin  / { sub(/.*inputs /, ""); split($0, inputs, ", "); print inputs[1]; exit }' <<< "$REPORT")
error_of "$DIGEST" "\"$SHUFFLE_INPUT\": 1"
error_of "0000000000000000" "\"$LABEL\": \"Shuffle HashJoin\""
