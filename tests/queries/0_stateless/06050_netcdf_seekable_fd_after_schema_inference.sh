#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_seekable_fd.nc

# 16 MB of data.
$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x FROM numbers(4000000) INTO OUTFILE '$FILE' FORMAT NetCDF"

# A regular file on stdin is a seekable file descriptor. Without `--structure`, the schema is
# inferred first, and the source is left wrapped in `PeekableReadBuffer` for the read. The data is
# still read by offsets, not copied into memory, so the peak memory usage stays below the size of
# the file. The limit leaves room for the buffers of the read, whose peak usage varies between runs.
# With several threads, the pipeline after the source is parallel, and `LIMIT 1` may return a row
# of any chunk; several chunks in flight also add to the peak memory usage. So the queries run in
# one thread.
$CLICKHOUSE_LOCAL --input-format NetCDF --max_threads 1 --print-profile-events --profile-events-delay-ms=-1 -q "SELECT x FROM table LIMIT 1" < "$FILE" 2>&1 \
    | grep -E '^[0-9]+$|MemoryTrackerPeakUsage' | sed -E 's/.*MemoryTrackerPeakUsage: ([0-9]+).*/\1/' \
    | awk 'NR == 1 { print } NR == 2 { print ($1 < 12000000 ? "the file is not copied" : "the file is copied: " $1) }'
$CLICKHOUSE_LOCAL --input-format NetCDF --max_threads 1 --max_memory_usage 12000000 -q "SELECT count(), min(x), max(x) FROM table" < "$FILE"

rm -f "$FILE"
