#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# Tag no-replicated-database: a Replicated database refuses a non-APPEND refreshable materialized view over a plain MergeTree table.

# A query reads the tables it resolved. When one of them is exchanged or dropped before the query is planned, the replicas
# would look up another table or none by its name, so the query is read without parallel replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PR_SETTINGS="enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_min_number_of_rows_per_replica = 0"
QUERY_BASED="parallel_replicas_plan_based = 0"
PLAN_BASED="parallel_replicas_plan_based = 1"
CUSTOM_KEY="parallel_replicas_custom_key = 'x', parallel_replicas_mode = 'custom_key_sampling', serialize_query_plan = 0"

# Returns 1 as soon as the file `GO` exists, and nothing if it does not appear in a minute.
GO="${CLICKHOUSE_TEST_UNIQUE_NAME}_go"
WAIT="SELECT 1 FROM numbers(3000) WHERE sleepEachRow(0.02) = 0 AND file(materialize('$GO'), '') != '' LIMIT 1 SETTINGS max_block_size = 1"
# Holds a read after its tables are resolved and before it is planned.
HOLD="($WAIT) = 1"

function http()
{
    ${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL&$1" --data-binary "$2"
}

# Swaps the tables of a held read: runs the statements after the first four arguments. Prints whether the read returned what it
# returns without the swap.
function read_during_swap()
{
    local name=$1 query=$2 settings=$3 setup=$4 before pid statement
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}" out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"
    echo go > "$CLICKHOUSE_USER_FILES/$GO"
    before=$($CLICKHOUSE_CLIENT -q "$setup $query")
    rm "$CLICKHOUSE_USER_FILES/$GO"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query SETTINGS $PR_SETTINGS, $settings, log_comment = 'swap: $name'" > "$out" &
    pid=$!
    while kill -0 "$pid" 2>/dev/null && [[ $(http "" "
        SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['SleepFunctionCalls'] > 0") != 1 ]]; do
        sleep 0.05
    done
    for statement in "${@:5}"; do
        # A synchronous drop, as in the test profile, would wait for the held read to finish.
        http "database_atomic_wait_for_drop_and_detach_synchronously=0" "$statement"
    done
    echo go > "$CLICKHOUSE_USER_FILES/$GO"
    wait "$pid"
    if [[ $(cat "$out") == "$before" ]]; then echo "$name: read the tables it resolved"; else echo "$name: expected $before, got $(cat "$out")"; fi
    rm "$out"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE c (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE dest (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR TO dest AS SELECT x FROM src;
    SYSTEM WAIT VIEW rmv;"
CREATE_TABLES="
    DROP TABLE IF EXISTS a;
    DROP TABLE IF EXISTS b;
    CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE b (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number + 1000 FROM numbers(1000);"

A_QUERY="SELECT sum(x) FROM a"
read_during_swap "query-based, dropped" "$A_QUERY WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 0" "$CREATE_TABLES" \
    "EXCHANGE TABLES a AND b" "DROP TABLE b"
read_during_swap "plan-based, dropped" "$A_QUERY WHERE $HOLD" "$PLAN_BASED, parallel_replicas_local_plan = 0" "$CREATE_TABLES" \
    "EXCHANGE TABLES a AND b" "DROP TABLE b"
# Without the drop, the name points to the other table.
read_during_swap "query-based, exchanged" "$A_QUERY WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 1" "$CREATE_TABLES" \
    "EXCHANGE TABLES a AND b"

# The replicas also look up by name the other tables of the query they get: a joined table, the table of an `IN` subquery.
JOIN="c INNER JOIN a USING (x)"
JOIN_QUERY="SELECT sum(x) FROM $JOIN"
IN_QUERY="SELECT sum(x) FROM c WHERE x IN (SELECT x FROM a)"
QUERY_BASED_REMOTE="$QUERY_BASED, parallel_replicas_local_plan = 0"
read_during_swap "query-based, JOIN" "$JOIN_QUERY WHERE $HOLD" "$QUERY_BASED_REMOTE" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"
read_during_swap "query-based, IN" "$IN_QUERY AND $HOLD" "$QUERY_BASED_REMOTE" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"
read_during_swap "query-based, JOIN in a subquery" "SELECT sum(x) FROM (SELECT x FROM $JOIN) WHERE $HOLD" "$QUERY_BASED_REMOTE" "$CREATE_TABLES" \
    "EXCHANGE TABLES a AND b"
read_during_swap "custom key, IN" "$IN_QUERY AND $HOLD" "$CUSTOM_KEY" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"

# A plan-based fragment names the `Set` table of an `IN`, also when the `IN` is in the plan of another set. Index analysis would
# build that other set on the initiator and ship its values.
CREATE_SETS="
    DROP TABLE IF EXISTS s;
    DROP TABLE IF EXISTS t;
    CREATE TABLE s (x UInt64) ENGINE = Set AS SELECT number FROM numbers(500);
    CREATE TABLE t (x UInt64) ENGINE = Set AS SELECT number + 500 FROM numbers(500);"
SET_QUERY="SELECT sum(x) FROM c WHERE x IN s"
for local_plan in 0 1; do
    read_during_swap "plan-based, Set, local plan $local_plan" "$SET_QUERY AND $HOLD" "$PLAN_BASED, parallel_replicas_local_plan = $local_plan" \
        "$CREATE_SETS" "EXCHANGE TABLES s AND t"
done
NESTED_SET_QUERY="SELECT sum(x) FROM c WHERE x IN (SELECT x FROM c WHERE x IN s)"
NESTED_SET_SETTINGS="$PLAN_BASED, parallel_replicas_local_plan = 0, use_index_for_in_with_subqueries = 0"
read_during_swap "plan-based, nested Set" "$NESTED_SET_QUERY AND $HOLD" "$NESTED_SET_SETTINGS" "$CREATE_SETS" "EXCHANGE TABLES s AND t"
# An `Alias` keeps its name when its target is exchanged. The target is resolved at the start of the planning, so the read is held
# later: while index analysis builds the set of another `IN`.
ALIAS_QUERY="SELECT sum(x) FROM c WHERE x IN al AND x IN ($WAIT)"
ALIAS_SETTINGS="$PLAN_BASED, parallel_replicas_local_plan = 0, use_index_for_in_with_subqueries = 1"
read_during_swap "plan-based, Alias of a Set" "$ALIAS_QUERY" "$ALIAS_SETTINGS" "$CREATE_SETS CREATE TABLE al ENGINE = Alias('s');" \
    "EXCHANGE TABLES s AND t"

# A `timeSeries*` table function is looked up again by each replica: the external samples table of the `TimeSeries` table.
# Qualified: the replicas resolve an unqualified argument in their default database (https://github.com/ClickHouse/ClickHouse/issues/118130).
TS_QUERY="SELECT sum(value) FROM timeSeriesSamples(${CLICKHOUSE_DATABASE}.ts)"
CREATE_SAMPLES="
    SET enable_time_series_table = 1;
    CREATE TABLE s1 (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp)
        AS SELECT number, number, number FROM numbers(1000);
    CREATE TABLE s2 (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp)
        AS SELECT number, number, number + 1000 FROM numbers(1000);
    CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 8 DATA s1;"
read_during_swap "query-based, timeSeriesSamples" "$TS_QUERY WHERE $HOLD" "$QUERY_BASED_REMOTE" "$CREATE_SAMPLES" "EXCHANGE TABLES s1 AND s2"

# A non-APPEND refreshable materialized view exchanges its target with a new table and drops the old one on every refresh.
DEST_QUERY="SELECT sum(x) FROM dest"
REFRESH=("INSERT INTO src VALUES (1000000)" "SYSTEM REFRESH VIEW rmv" "SYSTEM WAIT VIEW rmv")
read_during_swap "query-based, refreshed" "$DEST_QUERY WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 1" "" "${REFRESH[@]}"
read_during_swap "plan-based, refreshed" "$DEST_QUERY WHERE $HOLD" "$PLAN_BASED, parallel_replicas_local_plan = 0" "" "${REFRESH[@]}"

# Without a swap, the tables are read with parallel replicas. The plan-based analysis keeps the target of the view local anyway.
CONTROLS=""
function read_without_swap()
{
    CONTROLS+="$2 SETTINGS $PR_SETTINGS, $3, log_comment = 'no swap: $1' FORMAT Null;"
}
read_without_swap "query-based" "$A_QUERY" "$QUERY_BASED"
read_without_swap "plan-based" "$A_QUERY" "$PLAN_BASED"
read_without_swap "query-based, JOIN" "$JOIN_QUERY" "$QUERY_BASED"
read_without_swap "query-based, IN" "$IN_QUERY" "$QUERY_BASED"
read_without_swap "custom key, IN" "$IN_QUERY" "$CUSTOM_KEY"
read_without_swap "plan-based, Set" "$SET_QUERY" "$PLAN_BASED"
read_without_swap "plan-based, nested Set" "$NESTED_SET_QUERY" "$NESTED_SET_SETTINGS"
read_without_swap "plan-based, Alias of a Set" "$ALIAS_QUERY" "$ALIAS_SETTINGS"
read_without_swap "query-based, timeSeriesSamples" "$TS_QUERY" "$QUERY_BASED"
read_without_swap "query-based, timeSeriesSamples in a subquery" "SELECT sum(value) FROM (${TS_QUERY/sum(value)/value})" "$QUERY_BASED_REMOTE"
read_without_swap "query-based, target of the view" "$DEST_QUERY" "$QUERY_BASED"

# A read with parallel replicas has a coordinator, or, with a custom key, sends a query to each replica.
$CLICKHOUSE_CLIENT -q "
    $CONTROLS
    SYSTEM FLUSH LOGS query_log;
    SELECT log_comment, if(ProfileEvents['ParallelReplicasQueryCount'] > 0 OR query_id IN (
        SELECT initial_query_id FROM system.query_log WHERE event_date >= yesterday() AND NOT is_initial_query), 'parallel replicas', 'local')
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
        AND match(log_comment, '^(no )?swap: ')
    ORDER BY event_time_microseconds;
    DROP TABLE ts, s1, s2, rmv, dest, src, a, b, c, al, s, t;"
rm "$CLICKHOUSE_USER_FILES/$GO"
