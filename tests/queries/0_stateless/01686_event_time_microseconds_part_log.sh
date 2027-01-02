#!/usr/bin/env bash
set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


# Disable force_primary_key_reverse_order: tests part_log with MergeTree, output depends on key direction
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

${CLICKHOUSE_CLIENT} -q 'DROP TABLE IF EXISTS table_with_single_pk'

# TRUNCATE leaves a part that is still referenced to the cleanup thread, which needs two passes: the part, then the empty part covering it.
${CLICKHOUSE_CLIENT} -q '
    CREATE TABLE table_with_single_pk
    (
      key UInt8,
      value String
    )
    ENGINE = MergeTree
    ORDER BY key
    SETTINGS old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0
'

${CLICKHOUSE_CLIENT} -q 'INSERT INTO table_with_single_pk SELECT number, toString(number % 10) FROM numbers(1000000)'

# Check NewPart
${CLICKHOUSE_CLIENT} -q 'SYSTEM FLUSH LOGS part_log'
${CLICKHOUSE_CLIENT} -q "
    WITH (
         SELECT (event_time, event_time_microseconds)
         FROM system.part_log
         WHERE event_date >= yesterday() AND event_time >= now() - 600 AND table = 'table_with_single_pk' AND database = currentDatabase() AND event_type = 'NewPart'
         ORDER BY event_time DESC
         LIMIT 1
    ) AS time
  SELECT if(dateDiff('second', toDateTime(time.2), toDateTime(time.1)) = 0, 'ok', 'fail')"

# Now let's check RemovePart
${CLICKHOUSE_CLIENT} -q 'TRUNCATE TABLE table_with_single_pk'

# Wait until parts are removed
function get_inactive_parts_count() {
    table_name=$1
    ${CLICKHOUSE_CLIENT} -q "
        SELECT
            count()
        FROM
            system.parts
        WHERE
            table = 'table_with_single_pk'
        AND
            active = 0
        AND
            database = '${CLICKHOUSE_DATABASE}'
    "
}

TIMEOUT=60
function wait_table_inactive_parts_are_gone() {
    table_name=$1

    local TIMELIMIT=$((SECONDS+TIMEOUT))
    while [ $SECONDS -lt "$TIMELIMIT" ]
    do
        count=$(get_inactive_parts_count $table_name)
        if [[ count -gt 0 ]]
        then
            sleep 1
        else
            break
        fi
    done
}

wait_table_inactive_parts_are_gone table_with_single_pk

${CLICKHOUSE_CLIENT} -q 'SYSTEM FLUSH LOGS part_log;'
${CLICKHOUSE_CLIENT} -q "
    WITH (
         SELECT (event_time, event_time_microseconds)
         FROM system.part_log
         WHERE event_date >= yesterday() AND event_time >= now() - 600 AND table = 'table_with_single_pk' AND database = currentDatabase() AND event_type = 'RemovePart'
         ORDER BY event_time DESC
         LIMIT 1
    ) AS time
    SELECT if(dateDiff('second', toDateTime(time.2), toDateTime(time.1)) = 0, 'ok', 'fail')"

${CLICKHOUSE_CLIENT} -q 'DROP TABLE table_with_single_pk'
