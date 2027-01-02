#!/usr/bin/env bash

# A FileLog table on a directory repeats a skipped round, and a failed round that has read nothing, by itself: no file changes after the
# cause is gone. A failed round that has read something is not repeated until a file changes, because its records are skipped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
select_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_select

rm -rf "${logs_dir:?}"
mkdir -p "${logs_dir}"/{failed,skipped,backoff,read}
echo '{"a":1}' | tee "${logs_dir}/failed/a.jsonl" > "${logs_dir}/backoff/a.jsonl"
for i in {1..60}; do echo "{\"a\":$i}"; done > "${logs_dir}/skipped/a.jsonl"
for i in {1..20}; do echo "{\"a\":$i}"; done > "${logs_dir}/read/a.jsonl"

function query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1"
}

function wait_for()
{
    local deadline=$((SECONDS + 120))
    while [ "$(query "$1")" != 1 ]; do
        [ $SECONDS -ge $deadline ] && echo "Timeout: $1" && return
        sleep 0.2
    done
}

# Usage: count_in_log <expression over the count> <condition>. `system.text_log` can exceed `max_rows_to_read` of the test profile.
function count_in_log()
{
    query "SYSTEM FLUSH LOGS text_log"
    query "SELECT $1 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND $2 SETTINGS max_rows_to_read = 0"
}

function wait_for_log()
{
    local deadline=$((SECONDS + 120))
    while [ "$(count_in_log 'count() > 0' "$1")" != 1 ]; do
        [ $SECONDS -ge $deadline ] && echo "Timeout: $1" && return
        sleep 0.2
    done
}

function too_many_parts_in()
{
    echo "logger_name LIKE '%StorageFileLog::threadFunc%' AND message LIKE '%Too many parts%' AND position(message, concat(char(39), currentDatabase(), '.$1 (')) > 0"
}

# This destination stays full until the end of the test, so every round of `fl_backoff` fails.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_full (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS parts_to_throw_insert = 1;
    INSERT INTO dst_full VALUES (0);
    CREATE TABLE fl_backoff (a UInt64) ENGINE = FileLog('${logs_dir}/backoff/', 'JSONEachRow')
        SETTINGS poll_directory_watch_events_backoff_init = 10;
    CREATE MATERIALIZED VIEW mv_backoff TO dst_full AS SELECT a FROM fl_backoff;
"

# The insert fails after a record was read. If the round were repeated by time, all 20 records would be skipped before the end of the test.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_read (a UInt64, CONSTRAINT c CHECK a >= 100) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE fl_read (a UInt64) ENGINE = FileLog('${logs_dir}/read/', 'JSONEachRow')
        SETTINGS poll_directory_watch_events_backoff_init = 10, poll_directory_watch_events_backoff_max = 10,
                 max_block_size = 1, poll_max_batch_size = 1;
    CREATE MATERIALIZED VIEW mv_read TO dst_read AS SELECT a FROM fl_read;
"

echo '-- failed: the destination has too many parts, then the limit is raised'
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS parts_to_throw_insert = 1;
    CREATE TABLE fl_failed (a UInt64) ENGINE = FileLog('${logs_dir}/failed/', 'JSONEachRow')
        SETTINGS poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 1000,
                 poll_directory_watch_events_backoff_factor = 10000;
    CREATE MATERIALIZED VIEW mv_failed TO dst AS SELECT a FROM fl_failed;
"
wait_for "SELECT count() > 0 FROM dst"
echo '{"a":2}' >> "${logs_dir}/failed/a.jsonl"
wait_for_log "$(too_many_parts_in dst)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE dst MODIFY SETTING parts_to_throw_insert = 3000"
wait_for "SELECT countIf(a = 2) > 0 FROM dst"
$CLICKHOUSE_CLIENT -q "SELECT DISTINCT a FROM dst ORDER BY a"

echo '-- skipped: a direct SELECT still reads when the view is attached, then it is killed'
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_skipped (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE fl_skipped (a UInt64) ENGINE = FileLog('${logs_dir}/skipped/', 'JSONEachRow')
        SETTINGS poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 1000,
                 max_block_size = 1, poll_max_batch_size = 1;
"
$CLICKHOUSE_CLIENT --query_id "${select_id}" --max_threads 1 --stream_like_engine_allow_direct_select 1 \
    -q "SELECT sum(s) FROM (SELECT sleepEachRow(3) AS s FROM fl_skipped)" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '${select_id}' AND read_rows > 0"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv_skipped TO dst_skipped AS SELECT a FROM fl_skipped"
wait_for_log "logger_name LIKE concat('StorageFileLog (%', currentDatabase(), '%.fl_skipped)') AND message LIKE 'Another select query%'"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${select_id}' AND current_database = currentDatabase() SYNC" > /dev/null
wait
wait_for "SELECT countIf(a = 60) > 0 FROM dst_skipped"
$CLICKHOUSE_CLIENT -q "SELECT DISTINCT a FROM dst_skipped WHERE a = 60"

echo '-- read: a failed round that has read a record is repeated only after a file changes'
wait_for_log "logger_name LIKE '%StorageFileLog::threadFunc%' AND position(message, concat(' ', currentDatabase(), '.dst_read is violated')) > 0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE dst_read DROP CONSTRAINT c"
echo '{"a":100}' >> "${logs_dir}/read/a.jsonl"
wait_for "SELECT countIf(a = 100) > 0 FROM dst_read"
$CLICKHOUSE_CLIENT -q "SELECT uniqExact(a) > 15 FROM dst_read"

# The wait doubles from 10 ms: about 9 rounds in 3 s and 14 in 2 minutes. With a constant wait it is over 100 in 3 s.
echo '-- backoff: the wait grows while the cause stays'
count_in_log 'count() BETWEEN 2 AND 20' "$(too_many_parts_in dst_full)"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv_failed;
    DROP TABLE mv_skipped;
    DROP TABLE mv_backoff;
    DROP TABLE mv_read;
    DROP TABLE fl_failed;
    DROP TABLE fl_skipped;
    DROP TABLE fl_backoff;
    DROP TABLE fl_read;
    DROP TABLE dst;
    DROP TABLE dst_skipped;
    DROP TABLE dst_full;
    DROP TABLE dst_read;
"
rm -rf "${logs_dir:?}"
