#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trace_id=$($CLICKHOUSE_CLIENT --query 'SELECT generateUUIDv4()')
$CLICKHOUSE_CLIENT --query_id="$trace_id" \
    --opentelemetry-traceparent="00-${trace_id//-/}-0123456789abcdef-01" \
    --opentelemetry_trace_processors=1 --log_processors_profiles=1 \
    --query 'SELECT sum(number) FROM numbers(100) FORMAT Null'
$CLICKHOUSE_CLIENT --query 'SYSTEM FLUSH LOGS opentelemetry_span_log, processors_profile_log'

# For this query, every processor span must identify its own profile row.
$CLICKHOUSE_CLIENT --query "
    SELECT uniqExact(operation_name) > 1 AND countIf(
        (operation_name, attribute['processor_id']) NOT IN
        (SELECT processor_uniq_id, toString(id) FROM system.processors_profile_log
         WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$trace_id')) = 0
    FROM system.opentelemetry_span_log
    WHERE trace_id = toUUID('$trace_id') AND mapContains(attribute, 'thread_number')
    SETTINGS enable_parallel_replicas = 0"
