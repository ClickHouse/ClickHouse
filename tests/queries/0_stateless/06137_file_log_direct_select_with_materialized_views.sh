#!/usr/bin/env bash
# Tags: atomic-database, no-random-detach
# Tag atomic-database: a refreshable view in a Replicated database can refresh on another replica
# Tag no-random-detach: reattaching the refreshable view triggers an extra refresh, and reattaching the `FileLog` table
#                       restarts its streaming, which changes the output the test checks

# A direct SELECT from a FileLog table that has materialized views is refused, also between two streaming cycles:
# it would consume the records of the views. https://github.com/ClickHouse/ClickHouse/issues/108419

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
printf '{"a":1}\n{"a":2}\n{"a":3}\n' > "${dir}/a.jsonl"

# A single file and a 600 s backoff: after the run at CREATE TABLE no streaming cycle runs during the test.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log (a UInt64) ENGINE = FileLog('${dir}/a.jsonl', 'JSONEachRow')
        SETTINGS poll_directory_watch_events_backoff_init = 600000, poll_directory_watch_events_backoff_max = 600000;
    CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT a FROM file_log;
    CREATE TABLE rdst (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 100 YEAR SETTINGS refresh_retries = 0 APPEND TO rdst EMPTY
        AS SELECT a FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1;
"

echo '-- a direct SELECT while a materialized view is attached'
$CLICKHOUSE_CLIENT -q "SELECT a FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1 \
    | grep -o -m1 'with attached materialized views'

echo '-- a refresh of a refreshable view that reads the table'
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv; SYSTEM WAIT VIEW rmv;" 2>&1 \
    | grep -o -m1 'with attached materialized views'

echo '-- after DETACH of the materialized view, every record is read once'
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE mv;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
    SELECT a FROM (SELECT a FROM dst UNION ALL SELECT a FROM rdst) ORDER BY a;
"
printf '{"a":4}\n{"a":5}\n' >> "${dir}/a.jsonl"
$CLICKHOUSE_CLIENT -q "SELECT a FROM file_log ORDER BY a SETTINGS stream_like_engine_allow_direct_select = 1"

echo '-- after ATTACH of the materialized view'
$CLICKHOUSE_CLIENT -q "ATTACH TABLE mv"
$CLICKHOUSE_CLIENT -q "SELECT a FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1 \
    | grep -o -m1 'with attached materialized views'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv;
    DROP TABLE rmv;
    DROP TABLE dst;
    DROP TABLE rdst;
    DROP TABLE file_log;
"
rm -rf "${dir:?}"
