#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A UTF-16/UTF-32 source is converted to UTF-8 a whole buffer at a time, so the position in the source runs ahead
# of the data consumed by the parser. The source bytes must still be accounted in `read_bytes` (and so, in
# `read_bytes` quotas) exactly once, regardless of the format, the parallel parsing and the block size.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"

python3 -c "
import sys
d = sys.argv[1]
lines = ''.join('a' * 100 + '\n' for _ in range(1000))
json = ''.join('{\"x\":\"' + 'a' * 100 + '\"}\n' for _ in range(1000))
columns = '{\"x\":[' + ','.join('\"' + 'a' * 100 + '\"' for _ in range(1000)) + ']}'
files = {
    'utf32.csv': b'\xff\xfe\x00\x00' + ('x\n' + lines).encode('utf-32-le'),
    'utf16.csv': b'\xfe\xff' + ('x\n' + lines).encode('utf-16-be'),
    'utf32.txt': b'\xff\xfe\x00\x00' + lines.encode('utf-32-le'),
    'utf32.tsv': b'\xff\xfe\x00\x00' + ('x\n' + lines).encode('utf-32-le'),
    'utf32.jsonl': b'\xff\xfe\x00\x00' + json.encode('utf-32-le'),
    'utf32.json': b'\xff\xfe\x00\x00' + columns.encode('utf-32-le'),
}
for name, data in files.items():
    open(d + '/' + name, 'wb').write(data)
" "$DIR"

function check()
{
    local file=$1
    local format=$2
    local settings=$3
    local size
    size=$(stat -c %s "$DIR/$file")
    $CLICKHOUSE_LOCAL -q "SELECT sum(length(x)) FROM file('$DIR/$file', $format, 'x String') SETTINGS input_format_detect_utf_bom = 1, $settings FORMAT JSON" \
        | python3 -c "
import sys, json
r = json.load(sys.stdin)
read = r['statistics']['bytes_read']
size = int(sys.argv[1])
# The byte order mark and the bytes consumed to detect the format prefix may be charged to no block.
print(sys.argv[2], sys.argv[3], r['data'][0]['sum(length(x))'], 'OK' if size - 16 <= read <= size + 16 else f'read {read} of {size} bytes')
" "$size" "$file" "$format"
}

# Parallel parsing with several segments overcounts even for UTF-8 input: https://github.com/ClickHouse/ClickHouse/issues/143283
# So only the cases with a single segment are checked for it.
check utf32.csv CSVWithNames "input_format_parallel_parsing = 0"
check utf16.csv CSVWithNames "input_format_parallel_parsing = 0"
check utf32.csv CSVWithNames "input_format_parallel_parsing = 1, max_parsing_threads = 2"
# CSV and TSV read through a `PeekableReadBuffer` on top of the converting buffer.
check utf32.csv CSVWithNames "input_format_parallel_parsing = 0, max_block_size = 1"
check utf32.tsv TSVWithNames "input_format_parallel_parsing = 0, max_block_size = 1"
check utf32.txt LineAsString "input_format_parallel_parsing = 0, max_block_size = 1"
check utf32.txt LineAsString "input_format_parallel_parsing = 0"
check utf32.jsonl JSONEachRow "input_format_parallel_parsing = 1, max_parsing_threads = 2"
check utf32.jsonl JSONEachRow "input_format_parallel_parsing = 0, max_block_size = 10"
check utf32.json JSONColumns "input_format_parallel_parsing = 0"

rm -rf "$DIR"
