#!/usr/bin/env bash
# Tags: no-fasttest

# The structured cursor of a `FileLog` table (the cursor of an incremental refresh) is given by the user, so the range
# of the last read record in it (from `offset` to `end`) can span the whole file. The read checks the contents of this
# range by its hash, and it must read it in chunks, not allocate it as a whole: otherwise a query can allocate memory
# proportional to the size of the log.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

# 16 MiB of records of two bytes.
yes x | head -c 16777216 > "$dir/a.log"
$STREAMING_CLIENT -q "CREATE TABLE file_log (s String) ENGINE = FileLog('$dir/*.log', 'LineAsString') SETTINGS max_block_size = 1"

# The range of the cursor is the whole file: the read continues after its end, and there are no records left.
$STREAMING_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}" -q "
    SELECT count() FROM file_log STREAM BOUNDED CURSOR {'a%2Elog': {'offset': 0, 'end': 16777216}}
    SETTINGS max_memory_usage = 8388608"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT memory_usage < 8388608 FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}' AND type = 'QueryFinish'"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
