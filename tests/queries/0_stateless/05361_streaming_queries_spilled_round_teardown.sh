#!/usr/bin/env bash
# Tags: no-parallel-replicas
# no-parallel-replicas: streaming reads are always local.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_stream"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_stream_spilled_round;
    CREATE TABLE t_stream_spilled_round (k UInt64, v String) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
             add_minmax_index_for_block_number_column = 1, add_minmax_index_for_block_offset_column = 1;
    INSERT INTO t_stream_spilled_round SELECT number, toString(number) FROM numbers(20000);
"

: > "$OUT"

# The read round sorts by commit order and spills that sort, so the sort adds processors at run time.
# The last row comes from a second round, which starts after the first one is retired.
$CLICKHOUSE_CLIENT --enable_streaming_queries 1 --query_id "$QUERY_ID" -q "
    SELECT k FROM t_stream_spilled_round STREAM LIMIT 20001
    SETTINGS max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, max_block_size = 1000,
             max_threads = 1, log_processors_profiles = 1, log_queries = 1" > "$OUT" &
PID=$!
while clickhouse_test_time_left && kill -0 "$PID" 2>/dev/null && [ "$(wc -l < "$OUT")" -lt 20000 ]; do sleep 0.1; done
$CLICKHOUSE_CLIENT -q "INSERT INTO t_stream_spilled_round VALUES (20000, '20000')"
wait "$PID"
tail -n 1 "$OUT"
rm "$OUT"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log, processors_profile_log;

    -- positive control: the round did spill
    SELECT ProfileEvents['ExternalSortWritePart'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id = '$QUERY_ID';

    -- the profiles were logged, and every parent of a logged processor is itself a processor of the query
    WITH (SELECT groupArray(id) FROM system.processors_profile_log
          WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$QUERY_ID') AS ids
    SELECT countIf(notEmpty(parent_ids)) > 0, countIf(NOT hasAll(ids, parent_ids))
    FROM system.processors_profile_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$QUERY_ID';

    DROP TABLE t_stream_spilled_round;
"
