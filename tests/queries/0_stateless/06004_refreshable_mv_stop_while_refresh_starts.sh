#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# Tag zookeeper: the test creates a Replicated database, where refreshes are coordinated through Keeper.
# Tag no-parallel, no-fasttest: the fail point is global for the server, and it would pause the start of
# every coordinated refresh of other tests.

# `SYSTEM STOP VIEW` and `SYSTEM CANCEL VIEW` that come while a refresh is being started have to cancel it.
#
# To start a coordinated refresh, the scheduling thread records in Keeper that this replica runs it, and it
# releases the mutex of the refresh task for the time of that request. A stop or a cancellation that came
# during the request was forgotten when the thread went on: the refresh ran to the end, in a view that had
# been stopped. The fail point pauses the thread inside that window.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP="refresh_mv_pause_after_running_written"
db="${CLICKHOUSE_DATABASE}_repl"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "DROP DATABASE IF EXISTS $db SYNC" 2>/dev/null
}
trap cleanup EXIT

# The view never refreshes by itself: it is created empty, the next refresh by the schedule is far away,
# and a failed refresh is not retried.
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "
    CREATE DATABASE $db ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/stop_while_refresh_starts', 'shard1', 'replica1');
    CREATE MATERIALIZED VIEW $db.mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0 APPEND
        (x Int64) ENGINE = MergeTree ORDER BY x EMPTY AS SELECT 1 AS x;
"

# Requests a refresh and waits until the scheduling thread is paused after the request to Keeper.
function refresh_and_pause_at_start()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM ENABLE FAILPOINT $FP;
        SYSTEM REFRESH VIEW $db.mv;"

    if ! timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"
    then
        echo "FAIL: the refresh did not reach the fail point $FP"
        exit 1
    fi
}

function rows_and_exception()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1', (SELECT count() FROM $db.mv), if(exception = '', 'no exception', exception)
        FROM system.view_refreshes WHERE database = '$db' AND view = 'mv'"
}

# A stopped view is not waited for, so `SYSTEM WAIT VIEW` returns when the refresh that was being started
# is over. It must not have inserted anything.
refresh_and_pause_at_start
$CLICKHOUSE_CLIENT -q "
    SYSTEM STOP VIEW $db.mv;
    SYSTEM DISABLE FAILPOINT $FP;
    SYSTEM WAIT VIEW $db.mv;"
rows_and_exception '<1: stopped while the refresh was starting>'

# The interruption is forgotten when the next refresh starts.
$CLICKHOUSE_CLIENT -q "
    SYSTEM START VIEW $db.mv;
    SYSTEM REFRESH VIEW $db.mv;
    SYSTEM WAIT VIEW $db.mv;"
rows_and_exception '<2: the next refresh runs>'

refresh_and_pause_at_start
$CLICKHOUSE_CLIENT -q "
    SYSTEM CANCEL VIEW $db.mv;
    SYSTEM DISABLE FAILPOINT $FP;"
echo "<3: cancelled while the refresh was starting> $($CLICKHOUSE_CLIENT -q "SYSTEM WAIT VIEW $db.mv" 2>&1 | grep -o -m1 'REFRESH_FAILED')"
rows_and_exception '<3: cancelled while the refresh was starting>'

$CLICKHOUSE_CLIENT -q "
    SYSTEM REFRESH VIEW $db.mv;
    SYSTEM WAIT VIEW $db.mv;"
rows_and_exception '<4: the next refresh runs>'
