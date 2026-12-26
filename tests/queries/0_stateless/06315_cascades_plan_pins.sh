#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXPLAIN cascades_choices = 1` prints the choices of the Cascades plan: for each key (a group and its required
# properties) a label `D<n>.<fingerprint>`, the chosen alternative and the other alternatives. The parameter
# `_internal_cascades_choose` replaces the choice of a key with another alternative, for the plan `P<n>.<fingerprint>`.
# The labels depend on the memo, so the test reads them from the report; it prints only the plan shapes and the results.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE pins_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE pins_fact2 (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE pins_dim (k UInt64, name String) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE pins_fact_copy (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    INSERT INTO pins_fact SELECT number % 1000, number FROM numbers(20000);
    INSERT INTO pins_fact2 SELECT number % 1000, number * 3 FROM numbers(20000);
    INSERT INTO pins_dim SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO pins_fact_copy SELECT number % 1000, number FROM numbers(20000);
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

# The label `D<n>.<fingerprint>` of the key whose chosen alternative matches the pattern (the line after the key's header).
function label_of_chosen()
{
    awk -v pattern="$2" '/^ *D[0-9]+\.[0-9a-f]+  group/ { label = $1; next } label != "" && $0 ~ pattern { print label; exit } { label = "" }' <<< "$1"
}

# The label `P<n>.<fingerprint>` of the plan, from the first line of its report.
function plan_of()
{
    head -n1 <<< "$1" | awk '{ print $2 }'
}

function pins()
{
    echo "SET param__internal_cascades_choose = '{\"version\": 2, \"pins\": {\"$1\": {$2}}}';"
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
PINS=$(pins "$(plan_of "$REPORT")" "\"$LABEL\": \"Shuffle HashJoin\"")
echo "pinned: $(plan_shape "$JOIN_SMALL" | grep JoinLogical)"
report "$JOIN_SMALL" | grep -c -E "^pins: 1 applied|\[pinned\]"
# A query that runs writes the pins it applies to its log.
run "$JOIN_SMALL FORMAT Null SETTINGS send_logs_level = 'debug'" 2>&1 | grep -o -E "Pin D[0-9]+\.[0-9a-f]+: 'Shuffle HashJoin', the search chose 'Broadcast HashJoin'" | sed -E 's/D[0-9]+\.[0-9a-f]+/<label>/' | head -1
same_result "$JOIN_SMALL"
PINS=""

echo "-- 2. a shuffle join pinned to a broadcast join"
REPORT=$(report "$JOIN_LARGE")
LABEL=$(label_of_chosen "$REPORT" "^ *Shuffle HashJoin")
echo "chosen: $(plan_shape "$JOIN_LARGE" | grep JoinLogical)"
PINS=$(pins "$(plan_of "$REPORT")" "\"$LABEL\": \"Broadcast HashJoin\"")
echo "pinned: $(plan_shape "$JOIN_LARGE" | grep JoinLogical)"
same_result "$JOIN_LARGE"
PINS=""

echo "-- 3. an aggregation on one node pinned to a distributed aggregation"
REPORT=$(report "$AGGREGATION")
LABEL=$(label_of_chosen "$REPORT" "^ *Expression")
echo "chosen:"
plan_shape "$AGGREGATION"
PINS=$(pins "$(plan_of "$REPORT")" "\"$LABEL\": \"GatherExchange\"")
echo "pinned:"
plan_shape "$AGGREGATION"
same_result "$AGGREGATION"
PINS=""

echo "-- 4. a plan of an IN subquery, which only the trace log shows, pinned with the labels from the log"
IN_SUBQUERY="SELECT count() FROM pins_fact WHERE v IN (SELECT w FROM pins_fact2 GROUP BY w HAVING count() > 0)"
# Empty pins make every plan of the query write its fingerprint and its close calls to the trace log.
LOG=$(PINS="SET param__internal_cascades_choose = '{\"version\": 2, \"pins\": {}}';" run "$IN_SUBQUERY FORMAT Null SETTINGS send_logs_level = 'trace'" 2>&1)
# The plan of the subquery is the one with the `HAVING` filter; take its first close call.
SET_PLAN=$(awk '/Cascades plan with the fingerprint .*close calls:/ { match($0, /fingerprint [0-9a-f]+/); plan = substr($0, RSTART + 12, RLENGTH - 12); next }
    plan != "" && /^  D[0-9]+\.[0-9a-f]+  Filter HAVING/ { print plan; exit }' <<< "$LOG")
SET_PIN=$(awk -v plan="$SET_PLAN" '/Cascades plan with the fingerprint/ { current = ($0 ~ "fingerprint " plan ","); next }
    current && /^  D[0-9]+\.[0-9a-f]+  Filter HAVING/ { sub(/.*%  /, ""); print; exit }' <<< "$LOG")
PINS="SET param__internal_cascades_choose = '{\"version\": 2, \"pins\": {\"P2.$SET_PLAN\": {$SET_PIN}}}';"
run "$IN_SUBQUERY FORMAT Null SETTINGS send_logs_level = 'debug'" 2>&1 | grep -o -E "has [0-9]+ pins|Pin D[0-9]+\.[0-9a-f]+: '[A-Za-z]+', the search chose 'Filter HAVING'" | sed -E 's/D[0-9]+\.[0-9a-f]+/<label>/'
same_result "$IN_SUBQUERY"
PINS=""

# Counts the plans of each of the given queries and their distinct fingerprints, and prints the counts of the query
# that has the most distinct fingerprints. A fingerprint has 16 bits and takes in the name of the test database and the
# settings, so different plans of one query have one fingerprint in a few runs of 100000. The given queries have the
# same difference between their subqueries: plans that differ get one fingerprint in all the queries only when the
# fingerprint does not take in that difference.
function plans_and_fingerprints()
{
    for QUERY in "$@"
    do
        LOG=$(PINS="SET param__internal_cascades_choose = '{\"version\": 2, \"pins\": {}}';" run "$QUERY FORMAT Null SETTINGS send_logs_level = 'debug'" 2>&1)
        FINGERPRINTS=$(grep -o -E "Cascades plan with the fingerprint [0-9a-f]+ has no pins" <<< "$LOG" | awk '{ print $6 }')
        echo "plans: $(wc -l <<< "$FINGERPRINTS"), distinct fingerprints: $(sort -u <<< "$FINGERPRINTS" | wc -l)"
    done | sort | tail -n1
}

# Two subqueries that differ only in a table with the same columns are two plans with different fingerprints.
plans_and_fingerprints \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_fact GROUP BY k HAVING count() > 0)
        AND k IN (SELECT k FROM pins_fact_copy GROUP BY k HAVING count() > 0)" \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_fact GROUP BY k HAVING count() > 1)
        AND k IN (SELECT k FROM pins_fact_copy GROUP BY k HAVING count() > 1)"
# The same for two subqueries over one table that differ only in a predicate.
plans_and_fingerprints \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_fact WHERE v = 1 GROUP BY k HAVING count() > 0)
        OR k IN (SELECT k FROM pins_fact WHERE v = 2 GROUP BY k HAVING count() > 0)" \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_fact WHERE v = 3 GROUP BY k HAVING count() > 0)
        OR k IN (SELECT k FROM pins_fact WHERE v = 4 GROUP BY k HAVING count() > 0)"
# The same for two subqueries that differ only in a constant larger than 1 KiB.
plans_and_fingerprints \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_dim WHERE name != repeat('a', 2048) GROUP BY k HAVING count() > 0)
        OR k IN (SELECT k FROM pins_dim WHERE name != repeat('b', 2048) GROUP BY k HAVING count() > 0)" \
    "SELECT count() FROM pins_dim WHERE k IN (SELECT k FROM pins_dim WHERE name != repeat('c', 2048) GROUP BY k HAVING count() > 0)
        OR k IN (SELECT k FROM pins_dim WHERE name != repeat('d', 2048) GROUP BY k HAVING count() > 0)"
# A query that filters on `now64` has the same labels in every execution, so the labels of a report pin the next run.
NOW_QUERY="SELECT k, sum(v) FROM pins_fact WHERE v < toUnixTimestamp64Nano(now64(9)) GROUP BY k"
FIRST=$(report "$NOW_QUERY" | grep -o -E '\b[DP][0-9]+\.[0-9a-f]{4}\b' | sort -u)
SECOND=$(report "$NOW_QUERY" | grep -o -E '\b[DP][0-9]+\.[0-9a-f]{4}\b' | sort -u)
echo "labels with now64: $([ -n "$FIRST" ] && echo yes || echo no), the same in two reports: $([ "$FIRST" == "$SECOND" ] && echo yes || echo no)"

echo "-- 5. errors"
REPORT=$(report "$JOIN_SMALL")
PLAN=$(plan_of "$REPORT")
LABEL=$(label_of_chosen "$REPORT" "^ *Broadcast HashJoin")
function error_of()
{
    PINS=$(pins "$1" "$2")
    run "EXPLAIN cascades_choices = 1 $JOIN_SMALL" 2>&1 | grep -o -E "is not a key label of the form|is not in this plan|has no alternative 'No such join'|its alternatives are: [^.]*Shuffle HashJoin|was not used|^pins: [0-9]+ applied" | sort -u
    PINS=""
}
# The fingerprints change from run to run, so a fixed one could match a key of the plan; take one that no key has.
# `cascades_choices = 2` prints all keys.
UNUSED=$(comm -23 <(printf '%04x\n' {0..255}) <(run "EXPLAIN cascades_choices = 2 $JOIN_SMALL" | grep -o -E '\b[DP][0-9]+\.[0-9a-f]{4}\b' | sed 's/.*\.//' | sort -u) | head -n1)
error_of "$PLAN" "\"D1\": 1"
error_of "$PLAN" "\"D100000.$UNUSED\": 1"
error_of "$PLAN" "\"$LABEL\": \"No such join\""
# The key of the shuffle join's input is reached only when the join is pinned to the shuffle join.
SHUFFLE_INPUT=$(awk -v label="$LABEL" '$1 == label { found = 1; next } found && /Shuffle HashJoin  / { sub(/.*inputs /, ""); split($0, inputs, ", "); print inputs[1]; exit }' <<< "$REPORT")
SHUFFLE_INPUT=$(awk -v short="$SHUFFLE_INPUT" '{ label = $1; sub(/\..*/, "", label) } label == short && / group / { print $1; exit }' <<< "$REPORT")
error_of "$PLAN" "\"$SHUFFLE_INPUT\": 1"
# The pins of another plan are not applied to this one: the report has no `pins:` line.
echo "other plan: $(error_of "P1.$UNUSED" "\"$LABEL\": \"Shuffle HashJoin\"" | wc -l) lines"

$CLICKHOUSE_CLIENT -q "DROP TABLE pins_fact; DROP TABLE pins_fact2; DROP TABLE pins_dim; DROP TABLE pins_fact_copy;"
