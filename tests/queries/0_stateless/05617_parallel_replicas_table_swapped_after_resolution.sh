#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-fasttest
# Tag no-replicated-database: a Replicated database refuses a non-APPEND refreshable materialized view over a plain MergeTree table.
# Tag no-fasttest: each of the five swap cases holds a read for 3 seconds, too slow for the fast test (~17s).

# A query reads the table it resolved. When that table is exchanged or dropped before the query is planned, the replicas
# would look up another table or none by its name, so the query reads it without parallel replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PR_SETTINGS="enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_min_number_of_rows_per_replica = 0"
QUERY_BASED="parallel_replicas_plan_based = 0"
PLAN_BASED="parallel_replicas_plan_based = 1"
CREATE_TABLES="
    DROP TABLE IF EXISTS a;
    DROP TABLE IF EXISTS b;
    CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE b (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number + 1000 FROM numbers(1000);"

function used_parallel_replicas()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT ProfileEvents['ParallelReplicasQueryCount'] > 0 FROM system.query_log
        WHERE current_database = currentDatabase() AND query_id = '$1' AND type = 'QueryFinish'"
}

# Prints whether a read during which `swap` runs returned the table it resolved, and whether it used parallel replicas.
# A scalar subquery holds the read after the table is resolved and before it is planned. An attempt counts only if the
# swap finished while the read was still held.
function read_during_swap()
{
    local table=$1 settings=$2 setup=$3 swap=$4
    local out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out" err="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"
    for _ in {1..5}; do
        [[ -n "$setup" ]] && $CLICKHOUSE_CLIENT -q "$setup"
        local before
        before=$($CLICKHOUSE_CLIENT -q "SELECT sum(x) FROM $table")
        local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"
        $CLICKHOUSE_CLIENT --query_id "$query_id" -q "
            SELECT sum(x) FROM $table WHERE (SELECT sum(sleepEachRow(0.1)) FROM numbers(30) SETTINGS max_block_size = 1) = 0
            SETTINGS $PR_SETTINGS, $settings" > "$out" 2> "$err" &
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
            if [[ $(cat "$out") == "$before" ]]; then echo "read the table it resolved"; else cat "$out"; fi
            used_parallel_replicas "$query_id"
            rm -f "$out" "$err"
            return
        fi
    done
    echo "The swap never finished while the read was held"
}

for settings in "$QUERY_BASED" "$PLAN_BASED"; do
    read_during_swap a "$settings, parallel_replicas_local_plan = 0" "$CREATE_TABLES" "EXCHANGE TABLES a AND b; DROP TABLE b"
done

# Without the drop, the name points to the other table.
read_during_swap a "$QUERY_BASED, parallel_replicas_local_plan = 1" "$CREATE_TABLES" "EXCHANGE TABLES a AND b"

# A non-APPEND refreshable materialized view exchanges its target with a new table and drops the old one on every refresh.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE dest (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR TO dest AS SELECT x FROM src;
    SYSTEM WAIT VIEW rmv;"
REFRESH="INSERT INTO src VALUES (1000000); SYSTEM REFRESH VIEW rmv; SYSTEM WAIT VIEW rmv"
read_during_swap dest "$QUERY_BASED, parallel_replicas_local_plan = 1" "" "$REFRESH"
read_during_swap dest "$PLAN_BASED, parallel_replicas_local_plan = 0" "" "$REFRESH"

# Without a swap, the tables are read with parallel replicas. The plan-based analysis keeps the target of the view local anyway.
for args in "a|$QUERY_BASED" "a|$PLAN_BASED" "dest|$QUERY_BASED"; do
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "SELECT sum(x) FROM ${args%%|*} SETTINGS $PR_SETTINGS, ${args#*|}" > /dev/null
    used_parallel_replicas "$query_id"
done

$CLICKHOUSE_CLIENT -q "DROP VIEW rmv; DROP TABLE dest; DROP TABLE src; DROP TABLE IF EXISTS a; DROP TABLE IF EXISTS b"
