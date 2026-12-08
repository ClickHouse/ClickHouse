#!/usr/bin/env bash

# A trivial LIMIT over a view with `SQL SECURITY DEFINER` or `NONE` (read through `ReadFromSealedView`)
# runs the view on as many threads as the same view with `SQL SECURITY INVOKER`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
definer="definer06069_${CLICKHOUSE_DATABASE}_$RANDOM"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $definer;
CREATE USER $definer;
CREATE TABLE $db.t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
INSERT INTO $db.t SELECT number, number FROM numbers(10000);
GRANT SELECT ON $db.t TO $definer;
-- The WHERE makes the DEFINER and NONE views sealed; the DEFINER view is read by a user who is not its definer.
CREATE VIEW $db.v_definer DEFINER = $definer SQL SECURITY DEFINER AS SELECT k, v FROM $db.t WHERE v % 2 = 0;
CREATE VIEW $db.v_none SQL SECURITY NONE AS SELECT k, v FROM $db.t WHERE v % 2 = 0;
CREATE VIEW $db.v_invoker SQL SECURITY INVOKER AS SELECT k, v FROM $db.t WHERE v % 2 = 0;
EOF

# The minimal concurrent read sizes split the table into at least `max_threads` streams on any disk.
settings="max_threads = 4, enable_parallel_replicas = 0,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1"

declare -A query_ids
for view in invoker definer none; do
    query_ids[$view]="${CLICKHOUSE_DATABASE}_${view}_$RANDOM$RANDOM"
    ${CLICKHOUSE_CLIENT} --query_id "${query_ids[$view]}" --opentelemetry_start_trace_probability 1 \
        -q "SELECT * FROM $db.v_$view LIMIT 10 FORMAT Null SETTINGS $settings"
done

# The number of threads the executor of the query runs with.
function threads()
{
    local value
    for _ in {1..30}; do
        ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS opentelemetry_span_log"
        value=$(${CLICKHOUSE_CLIENT} -q "
            SELECT max(toUInt64(attribute['clickhouse.thread_num']))
            FROM system.opentelemetry_span_log
            WHERE finish_date >= yesterday() AND operation_name = 'PipelineExecutor::execute()'
                AND trace_id IN (
                    SELECT trace_id FROM system.opentelemetry_span_log
                    WHERE finish_date >= yesterday() AND operation_name = 'query' AND attribute['clickhouse.query_id'] = '$1')
            HAVING count() > 0
            SETTINGS enable_parallel_replicas = 0")
        if [ -n "$value" ]; then
            echo "$value"
            return
        fi
        sleep 0.5
    done
}

invoker_threads=$(threads "${query_ids[invoker]}")
echo "invoker_parallel $(( invoker_threads > 1 ))"
for view in definer none; do
    echo "$view $(( $(threads "${query_ids[$view]}") == invoker_threads ))"
done

${CLICKHOUSE_CLIENT} -q "DROP VIEW $db.v_definer; DROP USER $definer"
