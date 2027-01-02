#!/usr/bin/env bash
# Tags: no-parallel
# concurrent `FileLog` tests can delay the background task past the timeout on sanitizer builds.

set -eu

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data_dir="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
mkdir -p "$data_dir"
trap 'rm -rf "${data_dir:?}"' EXIT
printf '%s\n' '{"k":1}' '{"k":2}' > "$data_dir/rows.jsonl"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log (k UInt64, _offset String ALIAS concat('a', toString(k)))
    ENGINE = FileLog('${data_dir}/rows.jsonl', 'JSONEachRow')
    SETTINGS poll_directory_watch_events_backoff_max = 1000;

    CREATE MATERIALIZED VIEW mv ENGINE = Memory AS
    SELECT k, _offset AS label, _filename AS filename FROM file_log;
"

deadline=$((SECONDS + 120))
while true; do
    rows=$($CLICKHOUSE_CLIENT -q 'SELECT count() FROM mv')
    if (( rows >= 2 || SECONDS >= deadline )); then
        break
    fi
    sleep 1
done

$CLICKHOUSE_CLIENT -q "
    SELECT k, label, filename FROM mv ORDER BY k;
    DROP TABLE mv SYNC;
    DROP TABLE file_log SYNC;
"

if (( rows < 2 )); then
    echo "timed out waiting for two rows in the materialized view, got $rows." >&2
    exit 1
fi
