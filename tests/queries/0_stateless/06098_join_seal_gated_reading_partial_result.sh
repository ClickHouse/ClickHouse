#!/usr/bin/env bash
# Tags: no-random-detach
# no-random-detach: the polls of `system.processes` reattach the tables that the background `SELECT` reads, and the `SELECT`
# then does not start reading in time (as in `05443_merge_tree_lazy_materialization_partial_result`)
# With `partial_result_on_first_cancel`, the first cancel stops reading the probe table of a hash join,
# also when the probe table is read only after the runtime filter of the build table is ready.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_probe_partial;
    DROP TABLE IF EXISTS t_build_partial;
    CREATE TABLE t_probe_partial (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, auto_statistics_types = '';
    INSERT INTO t_probe_partial SELECT number FROM numbers(100000);
    CREATE TABLE t_build_partial (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    INSERT INTO t_build_partial SELECT number FROM numbers(100000);"

SETTINGS="enable_analyzer = 1, enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
          enable_join_runtime_filters_index_analysis = 0, enable_parallel_replicas = 0, query_plan_join_shard_by_pk_ranges = 0,
          query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'hash',
          max_threads = 1, max_block_size = 1000, max_execution_time = 30, timeout_overflow_mode = 'throw'"

# Every row of the probe table sleeps: without the cancel the query runs for 100 seconds and hits `max_execution_time`.
QUERY="SELECT count() >= 0 FROM (SELECT k FROM t_probe_partial WHERE sleepEachRow(0.001) = 0) AS p JOIN t_build_partial AS b ON p.k = b.k"

# The test is meaningful only if the probe table is read by `SealGatedRead`.
$CLICKHOUSE_CLIENT -q "
    SELECT count() > 0 FROM (EXPLAIN PIPELINE $QUERY SETTINGS $SETTINGS, enable_join_seal_gated_reading = 1)
    WHERE explain LIKE '%SealGatedRead%'"

for gated in 0 1; do
    QUERY_ID="${CLICKHOUSE_DATABASE}_seal_gated_partial_${gated}"
    CLIENT_OUT="${CLICKHOUSE_TMP}/seal_gated_partial_${gated}.out"
    CLIENT_ERR="${CLICKHOUSE_TMP}/seal_gated_partial_${gated}.err"

    $CLICKHOUSE_CLIENT --query_id="$QUERY_ID" -q "
        $QUERY SETTINGS $SETTINGS, enable_join_seal_gated_reading = $gated, partial_result_on_first_cancel = 1" > "$CLIENT_OUT" 2> "$CLIENT_ERR" &
    client_pid=$!

    i=0
    while [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID' AND read_rows > 0")" -lt 1 ]; do
        sleep 0.3
        i=$((i + 1))
        if [ "$i" -gt 200 ]; then
            echo "Query did not start in time" >&2
            kill -9 $client_pid 2>/dev/null
            exit 1
        fi
    done

    kill -INT $client_pid
    wait $client_pid

    echo "seal gated $gated: $(cat "$CLIENT_OUT")"
    if grep -q -F "Exception" "$CLIENT_ERR"; then
        cat "$CLIENT_ERR"
    fi

    rm -f "$CLIENT_OUT" "$CLIENT_ERR"
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t_probe_partial;
    DROP TABLE t_build_partial;"
