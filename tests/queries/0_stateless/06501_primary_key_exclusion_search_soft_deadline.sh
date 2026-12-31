#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# A global failpoint pauses primary-key exclusion searches across the server.

# With `timeout_overflow_mode = 'break'`, a primary-key exclusion search that starts after the
# execution deadline stops at its first probe and accepts the remaining marks, without an exception.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

failpoint=pause_before_primary_key_exclusion_search
client_log=$(mktemp "$CLICKHOUSE_TMP/pk_exclusion_soft_deadline.XXXXXX")
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint" >/dev/null 2>&1 || true; rm -f "$client_log"' EXIT

# Two parts of 128 granules of 8 rows: the byte limit is far above the size of a granule.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_pk_exclusion_soft_deadline (k UInt64, v UInt64)
    ENGINE = MergeTree ORDER BY (k, v)
    SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
    SYSTEM STOP MERGES t_pk_exclusion_soft_deadline;
    INSERT INTO t_pk_exclusion_soft_deadline SETTINGS async_insert = 0
        SELECT number % 16, intDiv(number, 16) FROM numbers(1024);
    INSERT INTO t_pk_exclusion_soft_deadline SETTINGS async_insert = 0
        SELECT number % 16, intDiv(number, 16) FROM numbers(1024);
"

query_id="pk_exclusion_soft_deadline_$(random_str 10)"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $failpoint"

# A disjunction on the second key column uses generic exclusion on each part.
timeout 60 $CLICKHOUSE_CLIENT --query_id "$query_id" --send_logs_level trace --query "
    SELECT count() FROM t_pk_exclusion_soft_deadline WHERE v = 3 OR v = 7
    SETTINGS max_execution_time = 1, timeout_overflow_mode = 'break',
        max_threads = 1, max_threads_for_indexes = 1,
        use_query_condition_cache = 0, use_statistics_for_part_pruning = 0,
        enable_parallel_replicas = 0
" > /dev/null 2>"$client_log" &
client_pid=$!

timeout 30 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $failpoint PAUSE"

# Keep the search paused until the deadline of the query has passed.
for _ in {1..600}
do
    expired=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND elapsed > 1.5")
    [ "$expired" = 1 ] && break
    sleep 0.1
done
echo "deadline passed: $expired"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint"

wait "$client_pid" && echo "query completed without exception"

# Each part is searched after the deadline, so each search stops at its first probe.
grep -c 'Used generic exclusion search .* with 1 steps (execution deadline reached' "$client_log" || true

$CLICKHOUSE_CLIENT --query "DROP TABLE t_pk_exclusion_soft_deadline"
