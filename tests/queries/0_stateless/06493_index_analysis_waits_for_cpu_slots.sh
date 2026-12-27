#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-parallel-replicas
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time, and the failpoint is global
# no-fasttest: uses a failpoint
# no-parallel-replicas: every replica analyzes the table, and together they need more slots than the workload has

# The workload scheduler grants the CPU slots of the parallel index analysis asynchronously. While parts are left, one
# more thread waits for them and starts the threads that analyze parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKLOAD="${CLICKHOUSE_DATABASE}_workload"
# Not per database: `CREATE OR REPLACE` then also replaces the resource of a killed run
RESOURCE="test_06493_cpu"
QUERY_ID="${CLICKHOUSE_DATABASE}_analysis_$RANDOM$RANDOM"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT slowdown_index_analysis_per_part" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id LIKE '${QUERY_ID}%' FORMAT Null" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS ${WORKLOAD}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS ${RESOURCE}" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    SYSTEM STOP MERGES t;
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1);
    INSERT INTO t SETTINGS async_insert = 0 VALUES (2);
    INSERT INTO t SETTINGS async_insert = 0 VALUES (3);
    INSERT INTO t SETTINGS async_insert = 0 VALUES (4);

    CREATE OR REPLACE RESOURCE ${RESOURCE} (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 1;
"

SETTINGS="workload = '${WORKLOAD}', max_threads = 4, max_threads_for_indexes = 4, use_concurrency_control = 1,
    use_concurrency_control_for_indexes = 1, use_query_condition_cache = 0, max_threads_min_free_memory_per_thread = 0"

# `mergeTreeAnalyzeIndexes` analyzes parts on a thread that already holds the only slot, so the waiting thread never gets one
echo "The calling thread throws while a thread waits for a slot"
timeout 60 $CLICKHOUSE_CLIENT --query_id "${QUERY_ID}_1" -q "
    SELECT count() FROM mergeTreeAnalyzeIndexes(currentDatabase(), t, k > 0)
    SETTINGS ${SETTINGS}, max_rows_to_read = 1, read_overflow_mode = 'throw'" 2>&1 \
    | grep -o -m1 'TOO_MANY_ROWS' || echo "The analysis has not failed as expected"

echo "Slots that arrive during the analysis of the first part are used"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT slowdown_index_analysis_per_part"
timeout 60 $CLICKHOUSE_CLIENT --query_id "${QUERY_ID}_2" -q "
    SELECT sum(k) FROM t WHERE k > 0 SETTINGS ${SETTINGS}" || echo "The analysis has not finished" &
# The calling thread takes its slot at the start of the analysis
for _ in {1..300}; do
    [[ $($CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "
        SELECT count() FROM system.processes
        WHERE query_id = '${QUERY_ID}_2' AND ProfileEvents['ConcurrencyControlSlotsAcquired'] > 0") == 1 ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -m -q "
    SELECT sleep(0.5) FORMAT Null;
    CREATE OR REPLACE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 4;
"
wait

# The failpoint sleeps for 3 seconds per part. If the other threads start only after the first part, that is two sleeps.
$CLICKHOUSE_CLIENT -m -q "
    SYSTEM DISABLE FAILPOINT slowdown_index_analysis_per_part;
    SYSTEM FLUSH LOGS query_log;
    SELECT query_duration_ms >= 3000, query_duration_ms < 6000 FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id = '${QUERY_ID}_2';

    DROP TABLE t;
"
