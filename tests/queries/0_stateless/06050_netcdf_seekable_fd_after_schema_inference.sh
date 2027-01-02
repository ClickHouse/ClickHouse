#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_seekable_fd.nc
PROFILE_EVENTS_FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_seekable_fd.profile_events

# 16 MB of data.
$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x FROM numbers(4000000) INTO OUTFILE '$FILE' FORMAT NetCDF"

# A regular file on stdin is a seekable file descriptor. Without `--structure`, the schema is
# inferred first, and the source is left wrapped in `PeekableReadBuffer` for the read. The data is
# still read by offsets, not copied into memory, so the peak memory usage stays below the size of
# the file. The limit leaves room for the buffers of the read, whose peak usage varies between runs.
# With several threads, the pipeline after the source is parallel, and `LIMIT 1` may return a row
# of any chunk; several chunks in flight also add to the peak memory usage. So the queries run in
# one thread. The profile events go to stderr, which is kept apart from the result: when both are in
# one stream, the order of their lines is not fixed, and there can be several `MemoryTrackerPeakUsage`
# lines, so the largest one is taken.
$CLICKHOUSE_LOCAL --input-format NetCDF --max_threads 1 --print-profile-events --profile-events-delay-ms=-1 -q "SELECT x FROM table LIMIT 1" < "$FILE" 2> "$PROFILE_EVENTS_FILE"
grep -oE 'MemoryTrackerPeakUsage: [0-9]+' "$PROFILE_EVENTS_FILE" \
    | awk '{ if ($2 > peak) peak = $2 } END { if (NR == 0) print "no MemoryTrackerPeakUsage"; else print (peak < 12000000 ? "the file is not copied" : "the file is copied: " peak) }'
$CLICKHOUSE_LOCAL --input-format NetCDF --max_threads 1 --max_memory_usage 12000000 -q "SELECT count(), min(x), max(x) FROM table" < "$FILE"

rm -f "$FILE" "$PROFILE_EVENTS_FILE"
