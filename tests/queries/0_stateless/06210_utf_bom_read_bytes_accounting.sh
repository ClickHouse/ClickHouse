#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reading the header of a UTF-16/UTF-32 file converts the whole source buffer at once.
# The bytes consumed this way must still be accounted in `read_bytes` (and so, in `read_bytes` quotas).

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"

$CLICKHOUSE_LOCAL -q "
INSERT INTO FUNCTION file('$DIR/utf32.csv', RawBLOB, 'raw String') SELECT concat(unhex('FFFE0000'), convertCharset(concat('x\n', repeat(concat(repeat('a', 100), '\n'), 1000)), 'UTF-8', 'UTF-32LE'));
INSERT INTO FUNCTION file('$DIR/utf16.csv', RawBLOB, 'raw String') SELECT concat(unhex('FEFF'), convertCharset(concat('x\n', repeat(concat(repeat('a', 100), '\n'), 1000)), 'UTF-8', 'UTF-16BE'));
"

for f in utf32.csv utf16.csv
do
    echo "$f $(stat -c %s "$DIR/$f")"
    $CLICKHOUSE_LOCAL -q "SELECT sum(length(x)) FROM file('$DIR/$f', CSVWithNames, 'x String') SETTINGS input_format_parallel_parsing = 0 FORMAT JSON" \
        | grep -E '"sum\(length\(x\)\)": |"bytes_read"' | tr -d '\t'
done

rm -rf "$DIR"
