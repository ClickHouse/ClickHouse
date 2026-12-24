#!/usr/bin/env bash
# Tags: atomic-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The setting is pinned in the view's SELECT (not the session) because that is what reaches the
# refresh context, where the drop of the temporary table runs.
# The refresh must still be running when `SYSTEM CANCEL VIEW` arrives. Under load a single client call
# can take about 10 seconds, so the refresh would take 500 seconds if it were not cancelled.
$CLICKHOUSE_CLIENT -q "
    create materialized view v refresh every 1 year settings refresh_retries = 0 (x UInt64)
        engine MergeTree order by x empty as
        select number + sleepEachRow(0.05) as x from numbers(10000)
        settings max_block_size = 1, max_threads = 1,
                 database_atomic_wait_for_drop_and_detach_synchronously = 1;
    system refresh view v;"

# Cancel only once the refresh has read a row, so there is a live pipeline to interrupt and the
# temporary table already exists.
for _ in {1..600}
do
    [ "`$CLICKHOUSE_CLIENT -q "select status = 'Running' and read_rows > 0 from system.view_refreshes where database = currentDatabase() and view = 'v'"`" = 1 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "system cancel view v"

for _ in {1..600}
do
    [ "`$CLICKHOUSE_CLIENT -q "select status from system.view_refreshes where database = currentDatabase() and view = 'v'"`" = Scheduled ] && break
    sleep 0.1
done

# The temporary table is dropped asynchronously, so give the background drop a moment to retire it
# before asserting that nothing is left behind.
for _ in {1..600}
do
    [ "`$CLICKHOUSE_CLIENT -q "select count() from system.tables where database = currentDatabase() and name like '.tmp.inner_id.%'"`" = 0 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "system flush logs query_log"

# 1: the drop of the temporary table must not fail. On failure its catch block logs this row before it
#    reports "Failed to drop temporary table after refresh". The type restricts this to the drop: the
#    cancelled refresh query is logged as ExceptionWhileProcessing.
# 2: the cancelled refresh query is in query_log, so 1 cannot pass because nothing was logged.
# 3: the temporary table must really be gone.
$CLICKHOUSE_CLIENT -q "
    select 'no failed temp drop', count() from system.query_log
        where event_date >= yesterday() and event_time >= now() - interval 10 minute
            and is_internal = 1
            and current_database = currentDatabase()
            and query like 'DROP TABLE IF EXISTS%.tmp.inner_id.%'
            and type = 'ExceptionBeforeStart'
        settings max_rows_to_read = 0;
    select 'cancelled refresh logged', count() > 0 from system.query_log
        where event_date >= yesterday() and event_time >= now() - interval 10 minute
            and is_internal = 1
            and current_database = currentDatabase()
            and query like 'INSERT INTO%.tmp.inner_id.%'
            and type = 'ExceptionWhileProcessing'
        settings max_rows_to_read = 0;
    select 'temp table dropped', count() from system.tables
        where database = currentDatabase() and name like '.tmp.inner_id.%';
    select 'refresh was cancelled', exception = 'cancelled' from system.view_refreshes
        where database = currentDatabase() and view = 'v';"
