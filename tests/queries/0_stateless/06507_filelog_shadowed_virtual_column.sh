#!/usr/bin/env bash
set -eu

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DATA_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
mkdir -p "$DATA_DIR"
trap 'rm -rf "${DATA_DIR:?}"' EXIT
printf '%s\n' '{"k":1,"_offset":"first"}' '{"k":2,"_offset":"second"}' > "$DATA_DIR/rows.jsonl"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log (k UInt64, _offset String)
    ENGINE = FileLog('${DATA_DIR}/', 'JSONEachRow');

    SELECT k, _offset, toTypeName(_offset), _filename
    FROM file_log ORDER BY k
    SETTINGS stream_like_engine_allow_direct_select = 1;

    DROP TABLE file_log SYNC;
"
