#!/usr/bin/env bash

# A materialized view does not read from its streaming source after a rename of the source.
# So the renamed source has no views and must not stream: the rows would be consumed and lost.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOG_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${LOG_DIR:?}"
mkdir -p "$LOG_DIR"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log (k UInt8) ENGINE = FileLog('$LOG_DIR/', 'CSV') SETTINGS poll_directory_watch_events_backoff_max = 1000;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY k AS SELECT k FROM file_log;
    RENAME TABLE file_log TO file_log_renamed;
"

printf '1\n2\n3\n' > "$LOG_DIR/a.csv"

# A direct read is refused while the table has views, and it returns only the rows that are not consumed yet.
for _ in {1..60}; do
    rows=$($CLICKHOUSE_CLIENT --stream_like_engine_allow_direct_select 1 -q "SELECT count() FROM file_log_renamed" 2>&1)
    [[ "$rows" == "3" ]] && break
    sleep 0.5
done
echo "rows in the renamed source: $rows" | head -n 1
$CLICKHOUSE_CLIENT -q "SELECT 'rows in the view:', count() FROM mv"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv;
    DROP TABLE file_log_renamed;
"
rm -rf "${LOG_DIR:?}"
