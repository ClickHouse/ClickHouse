#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trace_id=$($CLICKHOUSE_CLIENT --query 'SELECT generateUUIDv4()')
# Force a nonzero processor duration without assuming a particular machine speed.
$CLICKHOUSE_CLIENT --opentelemetry-traceparent="00-${trace_id//-/}-0123456789abcdef-01" \
    --opentelemetry_trace_processors=1 --log_processors_profiles=1 \
    --query 'SELECT sleepEachRow(0.05) FROM numbers(1) FORMAT Null'

$CLICKHOUSE_CLIENT --query 'SYSTEM FLUSH LOGS'
# The processor stopwatch runs inside the enclosing span. Compare the two
# durations in the same units, allowing for rounding of the span timestamps.
$CLICKHOUSE_CLIENT --query "
    WITH toUInt64(attribute['execution_time_ms']) AS elapsed_ms
    SELECT max(elapsed_ms) > 0 AND
           countIf(elapsed_ms * 1000 > finish_time_us - start_time_us + 1) = 0
    FROM system.opentelemetry_span_log
    WHERE trace_id = toUUID('$trace_id')
      AND mapContains(attribute, 'execution_time_ms')
    FORMAT TSV"
