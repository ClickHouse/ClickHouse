#!/usr/bin/env bash
# Tags: no-darwin
# no-darwin: there the table does not load the directory again, its watcher compares listings of the path

# Until a `FileLog` table has loaded the directory that replaced its own, a direct SELECT returns nothing and a RESET of one
# file is refused: the load reads all files from the start, so rows would come twice and the position would be lost.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${dir:?}"
mkdir -p "$dir"/{reset,select}{,.new}

$CLICKHOUSE_CLIENT -q "CREATE TABLE dst (t String, a UInt64) ENGINE = MergeTree ORDER BY (t, a)"
for t in reset select; do
    echo '{"a":1}' > "$dir/$t/f.log"
    # The new file has the inode of the old one, as a file system that reuses inode numbers can do.
    ln "$dir/$t/f.log" "$dir/$t.new/f.log"
    # The table looks for a new directory by itself only after an hour: the statements below run before it is loaded.
    echo "CREATE TABLE fl_$t (a UInt64) ENGINE = FileLog('$dir/$t/', 'JSONEachRow') SETTINGS poll_directory_watch_events_backoff_init = 3600000, poll_directory_watch_events_backoff_max = 3600000;"
done | $CLICKHOUSE_CLIENT

function select_directly()
{
    local name
    for name in "$@"; do
        echo "INSERT INTO dst SELECT '$name', a FROM fl_$name SETTINGS stream_like_engine_allow_direct_select = 1;"
    done | $CLICKHOUSE_CLIENT --send_logs_level=fatal
}

# A background task that has not run yet would load the new directory at once.
function wait_for_first_round()
{
    for _ in {1..600}; do
        [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.background_schedule_pool WHERE database = currentDatabase() AND startsWith(table, 'fl_') AND delayed") == 2 ]] && return
        sleep 0.1
    done
    echo "Timeout: the first round of the background tasks is not over"
    exit 1
}
wait_for_first_round

for t in reset select; do
    mv "$dir/$t" "$dir/$t.old"
    echo '{"a":2}' > "$dir/$t.new/f.log"
    mv "$dir/$t.new" "$dir/$t"
done

select_directly select
$CLICKHOUSE_CLIENT -q "SELECT 'rows read before the load', count() FROM dst"
$CLICKHOUSE_CLIENT -q "SYSTEM RESET FILELOG fl_reset FILE 'f.log' TO END" 2>&1 | grep -o 'its files are not loaded yet' | uniq

# A RESET of all files starts the load at once.
$CLICKHOUSE_CLIENT -q "SYSTEM RESET FILELOG fl_reset"
$CLICKHOUSE_CLIENT -q "SYSTEM RESET FILELOG fl_select"
for _ in {1..100}; do
    error=$($CLICKHOUSE_CLIENT -q "SYSTEM RESET FILELOG fl_reset FILE 'f.log' TO END" 2>&1) && error= && break
    sleep 0.2
done
[[ -n $error ]] && echo "The position was not reset: $error"

for t in reset select; do
    echo '{"a":3}' >> "$dir/$t/f.log"
done
for _ in {1..100}; do
    select_directly reset select
    [[ $($CLICKHOUSE_CLIENT -q "SELECT uniqExact(t) FROM dst WHERE a = 3") == 2 ]] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "SELECT t, arraySort(groupArray(a)) FROM dst GROUP BY t ORDER BY t"
$CLICKHOUSE_CLIENT -q "DROP TABLE fl_reset, fl_select, dst"
rm -rf "${dir:?}"
