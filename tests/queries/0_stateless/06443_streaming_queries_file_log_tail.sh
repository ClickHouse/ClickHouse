#!/usr/bin/env bash
# Tags: no-fasttest

# `STREAM TAIL` from a `FileLog` table does not read the complete records that exist at the start of the query:
# a bounded read returns nothing, and an unbounded read returns only the records written after its start
# and the records of the files that appear after its start.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

printf 'old1\nold2\n' > "$dir/a.log"
# An incomplete record at the end of the file.
printf 'old3\nincomplete' > "$dir/b.log"

$STREAMING_CLIENT -q "CREATE TABLE file_log (value String) ENGINE = FileLog('$dir/*.log', 'LineAsString') SETTINGS max_block_size = 1, poll_timeout_ms = 10"

echo "Bounded"
$STREAMING_CLIENT -q "SELECT count() FROM file_log STREAM BOUNDED TAIL"
$STREAMING_CLIENT -q "SELECT count() FROM file_log STREAM BOUNDED"

# Appends a record to the file until the query that is started in the background returns a row:
# the records appended before the start of the query are skipped by it.
wait_for_row()
{
    local out=$1
    local file=$2
    local record=$3
    for _ in {1..600}
    do
        [ -s "$out" ] && return
        printf '%s\n' "$record" >> "$file"
        sleep 0.1
    done
    echo "Timeout" >&2
}

echo "Unbounded, appended records"
out=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_appended.out
# Remove the output before starting each background query: the loops below wait for it to become non-empty,
# and the redirection of the background query may truncate a stale output only after the first check.
rm -f "$out"
$STREAMING_CLIENT -q "SELECT DISTINCT value FROM file_log STREAM TAIL WHERE value NOT LIKE '%incomplete%' LIMIT 1" > "$out" &
pid=$!
wait_for_row "$out" "$dir/a.log" "new"
wait $pid
cat "$out"

echo "Unbounded, new files"
rm -f "$out"
$STREAMING_CLIENT -q "SELECT DISTINCT value FROM file_log STREAM TAIL WHERE value NOT LIKE '%incomplete%' AND value != 'new' LIMIT 1" > "$out" &
pid=$!
for i in {1..600}
do
    [ -s "$out" ] && break
    printf 'first\n' > "$dir/c_$i.log"
    sleep 0.1
done
wait $pid
cat "$out"

rm -f "$out"
$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
