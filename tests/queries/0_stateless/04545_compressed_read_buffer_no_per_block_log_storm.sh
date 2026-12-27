#!/usr/bin/env bash
# Tags: no-random-merge-tree-settings
# no-random-merge-tree-settings: the test pins tiny compress blocks and a wide part on purpose

# `CompressedReadBufferFromFile` must not emit one TEST-level log line per decompressed block:
# assert the TEST log count stays tiny while many blocks are decompressed.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_read_buffer_log;
    CREATE TABLE t_read_buffer_log (s String)
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS max_compress_block_size = 128, marks_compress_block_size = 128,
             min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
             default_compression_codec = 'LZ4';
    INSERT INTO t_read_buffer_log SELECT leftPad(toString(number), 5000, 'a') FROM numbers(300);
"

query_id="read_buffer_log_${CLICKHOUSE_DATABASE}_$$"

# The column is a single stream of ~1.5 MB in blocks of at most 128 bytes -> its read
# decompresses many tiny blocks through one buffer. A single stream keeps the TEST logs of
# other read buffers (e.g. the filesystem cache) to a few lines. send_logs_level=test makes the
# server evaluate the `CompressedReadBufferFromFile` TEST logs (and hence the ProfileEvent
# LogTest counter) regardless of the server's own log level.
# use_uncompressed_cache=0: with the cache on, reads go through CachedCompressedReadBuffer
# (a different class without the removed logs), which would make the test pass even unfixed.
# enable_parallel_replicas=0: with parallel replicas another replica may do the read, and its
# ProfileEvents never reach this query's query_log row.
$CLICKHOUSE_CLIENT --send_logs_level=test --query_id="$query_id" -q "
    SET use_uncompressed_cache = 0, enable_parallel_replicas = 0;
    SELECT s FROM t_read_buffer_log FORMAT Null;
" 2>/dev/null

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# With the fix, LogTest is a handful (buffer-open + seek lines), while thousands of blocks
# are decompressed. Without the fix, LogTest ~= CompressedReadBufferBlocks (>> 1000).
$CLICKHOUSE_CLIENT -q "
    SELECT
        ProfileEvents['CompressedReadBufferBlocks'] > 1000 AS many_blocks,
        ProfileEvents['LogTest'] < 1000 AS few_test_logs
    FROM system.query_log
    WHERE query_id = '$query_id' AND current_database = currentDatabase()
      AND type = 'QueryFinish' AND read_rows > 0
    ORDER BY event_time_microseconds DESC
    LIMIT 1;
"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_read_buffer_log;"
