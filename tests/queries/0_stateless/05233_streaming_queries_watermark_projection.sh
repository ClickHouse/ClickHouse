#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_streaming_watermark_projection;
SET enable_streaming_queries = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET enable_analyzer = 1;
SET mutations_sync = 2;
SET optimize_use_projections = 1;
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_streaming_watermark_projection;

CREATE TABLE t_streaming_watermark_projection
(
    ts DateTime64(3),
    x UInt64,
    lag UInt64,
    PROJECTION commit_order (SELECT x, ts, _block_number, _block_offset ORDER BY _block_number, _block_offset),
    PROJECTION by_lag (SELECT lag, count() GROUP BY lag)
)
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, allow_commit_order_projection = 1,
         part_minmax_index_columns = 'with_block_number_offset',
         add_minmax_index_for_block_number_column = 1, add_minmax_index_for_block_offset_column = 1;

INSERT INTO t_streaming_watermark_projection SELECT toDateTime64('2020-01-01 00:00:00', 3) + number, number, number % 3 FROM numbers(6);

ALTER TABLE t_streaming_watermark_projection MATERIALIZE PROJECTION commit_order;

SELECT x, timeAttribute() FROM t_streaming_watermark_projection STREAM WATERMARK FOR ts AS ts - INTERVAL 1 SECOND LIMIT 6;

-- The watermark expression reads a column the commit-order projection does not store.
SELECT x, timeAttribute() FROM t_streaming_watermark_projection STREAM WATERMARK FOR ts AS ts - toIntervalSecond(lag) LIMIT 6;

SELECT x FROM t_streaming_watermark_projection STREAM WATERMARK FOR ts AS ts - toIntervalSecond(lag) WHERE timeAttribute() = ts LIMIT 6;
"

# The per-round read plan is built at runtime and is invisible to EXPLAIN. With `lag` in the watermark,
# only the data stream can read the projection: it stores `ts`, the column of the time attribute, and not `lag`.
output=$($CLICKHOUSE_CLIENT -q "
SELECT x, timeAttribute() FROM t_streaming_watermark_projection STREAM WATERMARK FOR ts AS ts - toIntervalSecond(lag) LIMIT 6 FORMAT Null
SETTINGS enable_streaming_queries = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_analyzer = 1,
         optimize_use_projections = 1, send_logs_level = 'debug'
" 2>&1) || { echo "$output" >&2; exit 1; }
grep -o -m1 "Projection commit_order is selected" <<< "$output"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_streaming_watermark_projection"
