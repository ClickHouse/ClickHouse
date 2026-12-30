#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: the test finds the internal `DETACH` in the log by the UUID of the table.

# The internal `ATTACH` of `reattach_tables_before_query_execution_probability` is not a query text: it must attach back
# the inner table `.inner_id.<uuid>` of a materialized view under `enforce_strict_identifier_format`, and it is not
# logged in `system.query_log`, like the internal `DETACH`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM src;
    INSERT INTO src VALUES (1), (2), (3);
"

inner_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner_id.%'")
comment="${CLICKHOUSE_DATABASE}_reattach"

function was_reattached()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
            AND message = 'Waiting for detached table $inner_uuid to be no longer in use'
        SETTINGS max_rows_to_read = 0"
}

# The check whether the table is in use is a short probe of its locks, which can fail under load, and then the table is
# skipped. Retry until it is reattached.
reattached=0
for _ in {1..100}
do
    $CLICKHOUSE_CLIENT -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1, enforce_strict_identifier_format = 1, log_comment = '$comment'" 2>&1
    reattached=$(was_reattached)
    [[ "$reattached" == 1 ]] && break
done
echo "reattached: $reattached"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT countIf(is_initial_query AND type = 'QueryFinish') > 0, countIf(NOT is_initial_query)
    FROM system.query_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
        AND log_comment = '$comment'
    SETTINGS max_rows_to_read = 0"
