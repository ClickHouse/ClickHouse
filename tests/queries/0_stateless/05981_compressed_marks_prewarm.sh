#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prewarming of the mark cache decodes all marks of compressed marks files: it leaves the bit-packed marks in the cache,
# which take the same memory as the marks of uncompressed marks files, and a query after it decodes no marks.
# A query, in contrast, leaves a compressed marks file in the cache to decode its blocks on demand,
# see `05980_compressed_marks_decoded_on_demand`.
#
# It runs in `clickhouse-local` to have mark caches and counters of its own: the checks compare the numbers of
# decompressed blocks and the sizes of the caches, which other queries of a shared server would change.
#
# Every pair of tables differs only in the compression of marks, so the difference in the number of decompressed
# blocks between the tables of a pair is the number of decompressed blocks of marks.

$CLICKHOUSE_LOCAL --query "
    SET load_marks_asynchronously = 0, max_threads = 1, use_uncompressed_cache = 0;

    -- Marks that compress several times better than they are bit-packed, so a query does not decode them as a whole,
    -- and a skip index, whose marks are in a cache of their own.
    CREATE TABLE marks_compressed (k UInt64, s String, INDEX i s TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 16, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
        compress_marks = 1, marks_compress_block_size = 16384, min_compress_block_size = 1024, max_compress_block_size = 1024;
    CREATE TABLE marks_plain AS marks_compressed;
    ALTER TABLE marks_plain MODIFY SETTING compress_marks = 0;

    -- The repeated marks of a LowCardinality dictionary in small compressed blocks: the compressed file is several times
    -- larger than the bit-packed marks, which take almost nothing.
    CREATE TABLE marks_small_blocks_compressed (v LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 16, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
        compress_marks = 1, marks_compress_block_size = 512;
    CREATE TABLE marks_small_blocks_plain AS marks_small_blocks_compressed;
    ALTER TABLE marks_small_blocks_plain MODIFY SETTING compress_marks = 0;

    -- Compact parts: one file with the marks of all columns.
    CREATE TABLE marks_compact_compressed (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 16, min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000, prewarm_mark_cache = 0,
        compress_marks = 1, marks_compress_block_size = 16384, min_compress_block_size = 1024, max_compress_block_size = 1024;
    CREATE TABLE marks_compact_plain AS marks_compact_compressed;
    ALTER TABLE marks_compact_plain MODIFY SETTING compress_marks = 0;

    INSERT INTO marks_compressed SELECT number, toString(number) FROM numbers(400000);
    INSERT INTO marks_plain SELECT number, toString(number) FROM numbers(400000);
    INSERT INTO marks_small_blocks_compressed SELECT 'x' FROM numbers(50000);
    INSERT INTO marks_small_blocks_plain SELECT 'x' FROM numbers(50000);
    INSERT INTO marks_compact_compressed SELECT number, toString(number) FROM numbers(400000);
    INSERT INTO marks_compact_plain SELECT number, toString(number) FROM numbers(400000);

    CREATE TABLE checkpoints (step String, decompressed_blocks UInt64, mark_cache_bytes UInt64, index_mark_cache_bytes UInt64)
    ENGINE = Memory;
    CREATE VIEW checkpoint AS SELECT
        (SELECT sum(value) FROM system.events WHERE event = 'CompressedReadBufferBlocks') AS decompressed_blocks,
        (SELECT sum(value) FROM system.metrics WHERE metric = 'MarkCacheBytes') AS mark_cache_bytes,
        (SELECT sum(value) FROM system.metrics WHERE metric = 'IndexMarkCacheBytes') AS index_mark_cache_bytes;

    -- Prewarming, then a read of one range.
    SYSTEM CLEAR MARK CACHE;
    SYSTEM CLEAR INDEX MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_compressed;
    INSERT INTO checkpoints SELECT 'compressed prewarm', * FROM checkpoint;
    SELECT k, s FROM marks_compressed WHERE k = 123456;
    INSERT INTO checkpoints SELECT 'compressed range', * FROM checkpoint;

    SYSTEM CLEAR MARK CACHE;
    SYSTEM CLEAR INDEX MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_plain;
    INSERT INTO checkpoints SELECT 'plain prewarm', * FROM checkpoint;
    SELECT k, s FROM marks_plain WHERE k = 123456;
    INSERT INTO checkpoints SELECT 'plain range', * FROM checkpoint;

    -- A read of one range, which leaves the marks to be decoded on demand, then prewarming.
    SYSTEM CLEAR MARK CACHE;
    SYSTEM CLEAR INDEX MARK CACHE;
    SELECT k, s FROM marks_compressed WHERE k = 123456;
    INSERT INTO checkpoints SELECT 'compressed range without prewarm', * FROM checkpoint;
    SYSTEM PREWARM MARK CACHE marks_compressed;
    INSERT INTO checkpoints SELECT 'compressed range then prewarm', * FROM checkpoint;

    SYSTEM CLEAR MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_small_blocks_compressed;
    INSERT INTO checkpoints SELECT 'small blocks compressed prewarm', * FROM checkpoint;
    SYSTEM CLEAR MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_small_blocks_plain;
    INSERT INTO checkpoints SELECT 'small blocks plain prewarm', * FROM checkpoint;

    SYSTEM CLEAR MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_compact_compressed;
    INSERT INTO checkpoints SELECT 'compact compressed prewarm', * FROM checkpoint;
    SYSTEM CLEAR MARK CACHE;
    SYSTEM PREWARM MARK CACHE marks_compact_plain;
    INSERT INTO checkpoints SELECT 'compact plain prewarm', * FROM checkpoint;

    WITH
        (SELECT mapFromArrays(groupArray(step), groupArray(decompressed_blocks)) FROM checkpoints) AS blocks,
        (SELECT mapFromArrays(groupArray(step), groupArray(mark_cache_bytes)) FROM checkpoints) AS bytes,
        (SELECT mapFromArrays(groupArray(step), groupArray(index_mark_cache_bytes)) FROM checkpoints) AS index_bytes,
        -- The decompressed blocks of marks in the read after prewarming.
        (blocks['compressed range'] - blocks['compressed prewarm']) - (blocks['plain range'] - blocks['plain prewarm']) AS range
    SELECT check.1 AS name, check.2 AS ok, if(ok, [], check.3) AS numbers_if_not_ok
    FROM
    (
        SELECT arrayJoin([
            ('Prewarmed marks take the same memory as uncompressed marks',
                bytes['compressed prewarm'] > 0 AND bytes['compressed prewarm'] = bytes['plain prewarm'],
                [toInt64(bytes['compressed prewarm']), toInt64(bytes['plain prewarm'])]),
            ('Prewarmed marks of a skip index take the same memory as uncompressed marks',
                index_bytes['compressed prewarm'] > 0 AND index_bytes['compressed prewarm'] = index_bytes['plain prewarm'],
                [toInt64(index_bytes['compressed prewarm']), toInt64(index_bytes['plain prewarm'])]),
            ('A read after prewarming decodes no marks',
                range = 0 AND bytes['compressed range'] = bytes['compressed prewarm'],
                [range, toInt64(bytes['compressed range']), toInt64(bytes['compressed prewarm'])]),
            ('Prewarming decodes the marks that a query has left to be decoded on demand',
                bytes['compressed range without prewarm'] < bytes['plain prewarm']
                    AND bytes['compressed range then prewarm'] = bytes['plain prewarm'],
                [toInt64(bytes['compressed range without prewarm']), toInt64(bytes['compressed range then prewarm']),
                    toInt64(bytes['plain prewarm'])]),
            ('Prewarming does not keep a compressed file larger than the bit-packed marks',
                bytes['small blocks compressed prewarm'] > 0
                    AND bytes['small blocks compressed prewarm'] = bytes['small blocks plain prewarm'],
                [toInt64(bytes['small blocks compressed prewarm']), toInt64(bytes['small blocks plain prewarm'])]),
            ('Prewarmed marks of a compact part take the same memory as uncompressed marks',
                bytes['compact compressed prewarm'] > 0 AND bytes['compact compressed prewarm'] = bytes['compact plain prewarm'],
                [toInt64(bytes['compact compressed prewarm']), toInt64(bytes['compact plain prewarm'])])
        ]) AS check
    );
"
