#!/usr/bin/env bash

# A direct SELECT from a `FileLog` table whose directory has no files returns no rows, also when it reads the
# virtual columns. See https://github.com/ClickHouse/ClickHouse/issues/143841

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR:?}"
mkdir -p "${DATA_DIR}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log (s String)
    ENGINE = FileLog('${DATA_DIR}/', 'JSONEachRow')
    SETTINGS handle_error_mode = 'stream';

    SELECT s, _filename, _offset, _table, _raw_record, _error
    FROM file_log
    FORMAT TSVWithNames
    SETTINGS stream_like_engine_allow_direct_select = 1, send_logs_level = 'error';

    SELECT count()
    FROM file_log
    WHERE _filename != ''
    SETTINGS stream_like_engine_allow_direct_select = 1, send_logs_level = 'error';

    DROP TABLE file_log SYNC;
"

rm -rf "${DATA_DIR:?}"
