#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-fasttest
# Tag no-replicated-database: a Replicated database refuses a non-APPEND refreshable materialized view over a plain MergeTree table.
# Tag no-fasttest: each of the fourteen swap cases holds a read for 3 seconds, too slow for the fast test (~45s).

# A query reads the tables it resolved. When one of them is exchanged or dropped before the query is planned, the replicas
# would look up another table or none by its name, so the query is read without parallel replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PR_SETTINGS="enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_min_number_of_rows_per_replica = 0"
QUERY_BASED="parallel_replicas_plan_based = 0"
PLAN_BASED="parallel_replicas_plan_based = 1"
CUSTOM_KEY="parallel_replicas_custom_key = 'x', parallel_replicas_mode = 'custom_key_sampling', serialize_query_plan = 0"
CREATE_TABLES="
    DROP TABLE IF EXISTS a;
    DROP TABLE IF EXISTS b;
    CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE b (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number + 1000 FROM numbers(1000);"
$CLICKHOUSE_CLIENT -q "CREATE TABLE c (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000)"
# Holds a read after its tables are resolved and before it is planned.
HOLD="(SELECT sum(sleepEachRow(0.1)) FROM numbers(30) SETTINGS max_block_size = 1) = 0"

# Whether the query read with parallel replicas: with a coordinator, or with a custom key, which sends a query to each replica.
function used_parallel_replicas()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT ProfileEvents['ParallelReplicasQueryCount'] > 0
            OR (SELECT count() FROM system.query_log WHERE initial_query_id = '$1' AND query_id != '$1') > 0
        FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '$1' AND type = 'QueryFinish'"
}

# Prints whether a read during which `swap` runs returned what it returns without the swap, and whether it used parallel
# replicas. An attempt counts only if the swap finished while the read was still held by `HOLD`.
function read_during_swap()
{
    local query=$1 settings=$2 setup=$3 swap=$4
    local out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out" err="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"
    for _ in {1..5}; do
        [[ -n "$setup" ]] && $CLICKHOUSE_CLIENT -q "$setup"
        local before
        before=$($CLICKHOUSE_CLIENT -q "${query/"$HOLD"/1}")
        local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"
        $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query SETTINGS $PR_SETTINGS, $settings" > "$out" 2> "$err" &
        local pid=$!
        while kill -0 "$pid" 2>/dev/null && [[ $($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['SleepFunctionCalls'] > 0") == 0 ]]; do
            sleep 0.05
        done
        # A synchronous drop, as in the test profile, would wait for the held read to finish.
        $CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously 0 -q "$swap"
        local held
        held=$($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['SleepFunctionCalls'] < 30")
        wait "$pid"
        if [[ $held == 1 ]]; then
            cat "$err" >&2
            if [[ $(cat "$out") == "$before" ]]; then echo "read the tables it resolved"; else cat "$out"; fi
            used_parallel_replicas "$query_id"
            rm -f "$out" "$err"
            return
        fi
    done
    echo "The swap never finished while the read was held"
}

for settings in "$QUERY_BASED" "$PLAN_BASED"; do
    read_during_swap "SELECT sum(x) FROM a WHERE $HOLD" "$settings, parallel_replicas_local_plan = 0" "$CREATE_TABLES" \
        "EXCHANGE TABLES a AND b; DROP TABLE b"
done

# Without the drop, the name points to the other table.
read_during_swap "SELECT sum(x) FROM a WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 1" "$CREATE_TABLES" \
    "EXCHANGE TABLES a AND b"

# The replicas also look up by name the other tables of the query they get: a joined table, the table of an `IN` subquery.
JOIN="c INNER JOIN a USING (x)"
IN_QUERY="SELECT sum(x) FROM c WHERE x IN (SELECT x FROM a)"
for query in "SELECT sum(x) FROM $JOIN WHERE $HOLD" "$IN_QUERY AND $HOLD" "SELECT sum(x) FROM (SELECT x FROM $JOIN) WHERE $HOLD"; do
    read_during_swap "$query" "$QUERY_BASED, parallel_replicas_local_plan = 0" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"
done
read_during_swap "$IN_QUERY AND $HOLD" "$CUSTOM_KEY" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"

# A plan-based fragment names the `Set` table of an `IN`, also when the `IN` is in the plan of another set. Index analysis would
# build that other set on the initiator and ship its values.
SET_QUERY="SELECT sum(x) FROM c WHERE x IN s"
CREATE_SETS="
    DROP TABLE IF EXISTS s;
    DROP TABLE IF EXISTS t;
    CREATE TABLE s (x UInt64) ENGINE = Set AS SELECT number FROM numbers(500);
    CREATE TABLE t (x UInt64) ENGINE = Set AS SELECT number + 500 FROM numbers(500);"
for local_plan in 0 1; do
    read_during_swap "$SET_QUERY AND $HOLD" "$PLAN_BASED, parallel_replicas_local_plan = $local_plan" "$CREATE_SETS" "EXCHANGE TABLES s AND t"
done
NESTED_SET_QUERY="SELECT sum(x) FROM c WHERE x IN (SELECT x FROM c WHERE x IN s)"
NESTED_SET_SETTINGS="$PLAN_BASED, parallel_replicas_local_plan = 0, use_index_for_in_with_subqueries = 0"
read_during_swap "$NESTED_SET_QUERY AND $HOLD" "$NESTED_SET_SETTINGS" "$CREATE_SETS" "EXCHANGE TABLES s AND t"
# An `Alias` keeps its name when its target is exchanged. The target is resolved at the start of the planning, so the read is held
# later: while index analysis builds the set of another `IN`.
$CLICKHOUSE_CLIENT -q "CREATE TABLE al ENGINE = Alias('s')"
ALIAS_QUERY="SELECT sum(x) FROM c WHERE x IN al AND x IN (SELECT number + sleepEachRow(0.1) FROM numbers(30) SETTINGS max_block_size = 1)"
ALIAS_SETTINGS="$PLAN_BASED, parallel_replicas_local_plan = 0, use_index_for_in_with_subqueries = 1"
read_during_swap "$ALIAS_QUERY" "$ALIAS_SETTINGS" "$CREATE_SETS" "EXCHANGE TABLES s AND t"

# A `timeSeries*` table function is looked up again by each replica: the external samples table of the `TimeSeries` table.
# Qualified: the replicas resolve an unqualified argument in their default database (https://github.com/ClickHouse/ClickHouse/issues/118130).
TS_QUERY="SELECT sum(value) FROM timeSeriesSamples(${CLICKHOUSE_DATABASE}.ts)"
CREATE_SAMPLES="
    SET enable_time_series_table = 1;
    DROP TABLE IF EXISTS ts;
    DROP TABLE IF EXISTS s1;
    DROP TABLE IF EXISTS s2;
    CREATE TABLE s1 (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp)
        AS SELECT number, number, number FROM numbers(1000);
    CREATE TABLE s2 (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp)
        AS SELECT number, number, number + 1000 FROM numbers(1000);
    CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 8 DATA s1;"
read_during_swap "$TS_QUERY WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 0" "$CREATE_SAMPLES" "EXCHANGE TABLES s1 AND s2"

# A non-APPEND refreshable materialized view exchanges its target with a new table and drops the old one on every refresh.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE dest (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR TO dest AS SELECT x FROM src;
    SYSTEM WAIT VIEW rmv;"
REFRESH="INSERT INTO src VALUES (1000000); SYSTEM REFRESH VIEW rmv; SYSTEM WAIT VIEW rmv"
read_during_swap "SELECT sum(x) FROM dest WHERE $HOLD" "$QUERY_BASED, parallel_replicas_local_plan = 1" "" "$REFRESH"
read_during_swap "SELECT sum(x) FROM dest WHERE $HOLD" "$PLAN_BASED, parallel_replicas_local_plan = 0" "" "$REFRESH"

# Without a swap, the tables are read with parallel replicas. The plan-based analysis keeps the target of the view local anyway.
for args in "SELECT sum(x) FROM a|$QUERY_BASED" "SELECT sum(x) FROM a|$PLAN_BASED" "SELECT sum(x) FROM dest|$QUERY_BASED" \
    "SELECT sum(x) FROM $JOIN|$QUERY_BASED" "$IN_QUERY|$QUERY_BASED" "$IN_QUERY|$CUSTOM_KEY" "$SET_QUERY|$PLAN_BASED" "$NESTED_SET_QUERY|$NESTED_SET_SETTINGS" "$ALIAS_QUERY|$ALIAS_SETTINGS" \
    "$TS_QUERY|$QUERY_BASED" "SELECT sum(value) FROM (${TS_QUERY/sum(value)/value})|$QUERY_BASED, parallel_replicas_local_plan = 0"; do
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "${args%%|*} SETTINGS $PR_SETTINGS, ${args#*|}" > /dev/null
    used_parallel_replicas "$query_id"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE ts; DROP TABLE s1; DROP TABLE s2; DROP VIEW rmv; DROP TABLE dest; DROP TABLE src; DROP TABLE IF EXISTS a; DROP TABLE IF EXISTS b; DROP TABLE c; DROP TABLE al; DROP TABLE s; DROP TABLE t"
