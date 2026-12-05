#!/usr/bin/env bash
# Tags: no-fasttest

# A file of a `FileLog` table is truncated and written again in place during a `STREAM BOUNDED` read.
# The rest of the contents that existed at the start of the query is lost, so the read continues with the new contents
# from the beginning (up to the size of the file at the start), and it never resumes at the old read position inside
# the new contents, which would return a part of a record.
# The old records have 7 bytes and the new ones 8 bytes, so a read at an old position inside the new contents returns
# a value that is neither an old nor a new record.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
out=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv
rm -rf "$dir" "$out"
mkdir -p "$dir"

seq 200001 200300 > "$dir/a.log"
$STREAMING_CLIENT -q "CREATE TABLE file_log (k UInt64) ENGINE = FileLog('$dir/*.log', 'CSV') SETTINGS max_block_size = 1"

$STREAMING_CLIENT -q "SELECT k, sleepEachRow(0.01) FROM file_log STREAM BOUNDED SETTINGS max_threads = 1 FORMAT TSV" > "$out" &
pid=$!

# Rewrite the file after the first row is returned.
while [ ! -s "$out" ] && kill -0 "$pid" 2>/dev/null; do
    sleep 0.05
done
seq 1000001 1000300 > "$dir/a.log"
wait "$pid"

# The old records are a prefix 200001, 200002, ..., followed by the new records 1000001, 1000002, ...
$CLICKHOUSE_LOCAL --input-format TSV --structure 'k UInt64, s UInt8' -q "
    SELECT
        length(all) > 0,
        length(arrayFilter(x -> x NOT BETWEEN 200001 AND 200300 AND x NOT BETWEEN 1000001 AND 1000300, all)),
        old = arrayMap(i -> toUInt64(200000 + i), range(1, length(old) + 1)),
        new = arrayMap(i -> toUInt64(1000000 + i), range(1, length(new) + 1)),
        arraySlice(all, 1, length(old)) = old
    FROM
    (
        SELECT
            groupArray(k) AS all,
            arrayFilter(x -> x < 1000000, all) AS old,
            arrayFilter(x -> x > 1000000, all) AS new
        FROM table
    )
    FORMAT TSV
" < "$out"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir" "$out"
