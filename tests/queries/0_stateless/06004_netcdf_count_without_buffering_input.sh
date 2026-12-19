#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_count_without_buffering.nc

# 16 MB of data.
$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x FROM numbers(4000000) INTO OUTFILE '$FILE' FORMAT NetCDF"

# Without seeks the input is read into memory to be parsed, but counting needs only the header and
# the size of the file. A source that reports its size is not read past the header.
echo "--- seeks disabled, the size is known"
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 -q "
    SELECT count() FROM file('$FILE', NetCDF, 'x Int32')
    SETTINGS input_format_allow_seeks = 0, use_cache_for_count_from_files = 0, optimize_count_from_files = 1, storage_file_read_method = 'pread'
" 2>&1 | grep -E '^[0-9]+$|ReadBufferFromFileDescriptorReadBytes' | sed -E 's/.*ReadBufferFromFileDescriptorReadBytes: ([0-9]+).*/\1/' | awk 'NR == 1 { print } NR == 2 { print ($1 < 4000000 ? "data is not read" : "data is read: " $1) }'

# A pipe does not report its size, so the data is skipped to measure it, but it is not kept in
# memory: the count fits in a memory limit that is smaller than the file, and reading the data
# does not.
echo "--- a pipe"
cat "$FILE" | $CLICKHOUSE_LOCAL --input-format NetCDF --structure 'x Int32' --max_memory_usage 8000000 -q "SELECT count() FROM table"
cat "$FILE" | $CLICKHOUSE_LOCAL --input-format NetCDF --structure 'x Int32' --max_memory_usage 8000000 -q "SELECT sum(x) FROM table" 2>&1 | grep -c -m1 "MEMORY_LIMIT_EXCEEDED"

rm -f "$FILE"
