#!/usr/bin/env bash
# A `FileLog` table whose file is missing when the server starts gets its row in `system.filelog_files` once the file appears.
# `clickhouse-local` loads the tables of `--path` like a server start does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"
cd "${WORKING_DIR}" || exit 1

LOCAL="${CLICKHOUSE_LOCAL} --path ${WORKING_DIR}/data --stream_like_engine_allow_direct_select 1"
ROWS="SELECT file_name, current_offset, file_size, num_records_read, state, empty(last_exception) FROM system.filelog_files"

echo '{"a":1}' > app.log
$LOCAL -q "
CREATE DATABASE db;
CREATE TABLE db.file_log (a UInt64) ENGINE = FileLog('app.log', 'JSONEachRow')
    SETTINGS poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 100;
SELECT a FROM db.file_log;
${ROWS};
" < /dev/null
# Not removed: a new file could get its inode, and then it would continue from the saved offset.
mv app.log old.log

# At most 60 seconds of waiting, which ends as soon as the row is there.
WAIT=$(for _ in {1..300}; do echo "SELECT sleepEachRow(0.2) FROM numbers(1) WHERE (SELECT count() FROM system.filelog_files) = 0 FORMAT Null;"; done)

# The load error of the missing file goes to stderr.
$LOCAL -q "
DESCRIBE TABLE db.file_log FORMAT Null;
SELECT 'missing', count() FROM system.filelog_files;
INSERT INTO FUNCTION file('app.log', 'JSONEachRow', 'a UInt64') VALUES (2);
${WAIT}
${ROWS};
SELECT a FROM db.file_log;
${ROWS};
" < /dev/null 2> /dev/null

cd "${CUR_DIR}" || exit 1
rm -rf "${WORKING_DIR}"
