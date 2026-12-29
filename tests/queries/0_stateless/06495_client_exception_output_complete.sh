#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Only Ctrl+C drops the rest of the output. A query that ends with an error prints the rows that came before the error,
# to a pipe as well as to a file.

file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"
fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"

function rows() { grep -o 'row_[0-9]' "$@" | paste -sd ' '; }

for format in TSV JSONCompactEachRow PrettyCompact
do
    # One row per block, and every row takes time, so the rows before the error reach the client.
    # They do not fit into a pipe, and its reader is late, so they are not written yet when the error comes.
    query="
        SELECT 'row_' || toString(number) || repeat('x', 100000), throwIf(sleepEachRow(0.2) = 0 AND number = 3) FROM numbers(10)
        SETTINGS max_block_size = 1, max_threads = 4, output_format_parallel_formatting = 1, output_format_pretty_color = 0
        FORMAT $format"

    echo "$format, pipe: $($CLICKHOUSE_CLIENT -q "$query" 2>/dev/null | (sleep 2; cat) | rows)"
    $CLICKHOUSE_CLIENT -q "$query" >"$file" 2>/dev/null
    echo "$format, file: $(rows "$file")"
done

# What the client prints after a query that has ended without Ctrl+C waits for a late reader too. The pipe is full at first.
rm -f "$fifo"
mkfifo "$fifo"
exec {writer}<>"$fifo" {reader}<"$fifo"
dd if=/dev/zero of="$fifo" bs=4096 oflag=nonblock 2>/dev/null
$CLICKHOUSE_CLIENT --time -q "SELECT 1 FORMAT Null" 2>"$fifo" {writer}>&- {reader}<&- &
sleep 4
exec {writer}>&-
echo "time after the query: $(tr -d '\0' <&"$reader" | grep -c -P '^\d+\.\d+$')"
wait
exec {reader}<&-

rm -f "$file" "$fifo"
