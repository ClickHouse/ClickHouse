#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A path that is not a regular file (a pipe, a named pipe) can be read only once.
# The inference of the structure and the query must read the same data.

# Piped stdin through its path.
printf 'a,b\n1,2\n3,4\n' | $CLICKHOUSE_LOCAL -q "SELECT * FROM file('/dev/stdin', CSVWithNames) ORDER BY a"

# More data than the inference reads.
{ echo 'a,b'; seq 0 299999 | awk '{print $1 "," $1 * 2}'; } \
    | $CLICKHOUSE_LOCAL -q "SELECT count(), min(a), max(a), sum(b) FROM file('/dev/stdin', CSVWithNames)"

# The format is detected from the data.
printf '{"a":1}\n{"a":2}\n' | $CLICKHOUSE_LOCAL -q "SELECT sum(a) FROM file('/dev/stdin')"

# A named pipe.
fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"
rm -f "$fifo"
mkfifo "$fifo"
printf 'a,b\n5,6\n7,8\n' > "$fifo" &
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$fifo', CSVWithNames) ORDER BY a"
wait
rm -f "$fifo"

# A named pipe with compressed data: the compression method is chosen by the extension.
fifo_gz="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv.gz"
rm -f "$fifo_gz"
mkfifo "$fifo_gz"
printf 'a,b\n9,10\n' | gzip > "$fifo_gz" &
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$fifo_gz', CSVWithNames)"
wait
rm -f "$fifo_gz"
