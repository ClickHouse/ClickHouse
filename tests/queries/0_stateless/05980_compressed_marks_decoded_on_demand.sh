#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A compressed marks file is decoded on demand: a read decodes only the compressed blocks with the marks it needs,
# every block is decoded at most once, also when later queries read the same marks, and the marks never take
# more memory in the mark cache than the bit-packed marks of an uncompressed marks file do.
#
# It runs in `clickhouse-local` to have a mark cache and counters of its own: the checks compare the numbers of
# decompressed blocks and the sizes of the mark cache, which other queries of a shared server would change.
#
# Every pair of tables differs only in the compression of marks, so the difference in the number of decompressed
# blocks between the tables of a pair is the number of decompressed blocks of marks.

# Vary the lengths within every granule so a point read only needs nearby marks in the size stream.
for version in with_size_stream adaptive; do
    echo "$version"
    $CLICKHOUSE_LOCAL --query "
    SET load_marks_asynchronously = 0, max_threads = 1, use_uncompressed_cache = 0;

    -- Marks that compress several times better than they are bit-packed: 6250 marks in 10 compressed blocks per file,
    -- and the blocks of data are small, so the offsets inside them repeat every few marks.
    CREATE TABLE marks_compressed (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 16, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
        string_serialization_version = '$version',
        compress_marks = 1, marks_compress_block_size = 16384, min_compress_block_size = 1024, max_compress_block_size = 1024;
    CREATE TABLE marks_plain AS marks_compressed;
    ALTER TABLE marks_plain MODIFY SETTING compress_marks = 0;

    -- The repeated marks of a LowCardinality dictionary in small compressed blocks: the compressed file is larger
    -- than the bit-packed marks, which take almost nothing.
    CREATE TABLE marks_small_blocks_compressed (v LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 16, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
        compress_marks = 1, marks_compress_block_size = 512;
    CREATE TABLE marks_small_blocks_plain AS marks_small_blocks_compressed;
    ALTER TABLE marks_small_blocks_plain MODIFY SETTING compress_marks = 0;

    INSERT INTO marks_compressed SELECT number, concat(toString(number), repeat('x', number % 3)) FROM numbers(100000);
    INSERT INTO marks_plain SELECT number, concat(toString(number), repeat('x', number % 3)) FROM numbers(100000);
    INSERT INTO marks_small_blocks_compressed SELECT 'x' FROM numbers(12500);
    INSERT INTO marks_small_blocks_plain SELECT 'x' FROM numbers(12500);

    CREATE TABLE checkpoints (step String, decompressed_blocks UInt64, mark_cache_bytes UInt64) ENGINE = Memory;
    CREATE VIEW checkpoint AS SELECT
        (SELECT sum(value) FROM system.events WHERE event = 'CompressedReadBufferBlocks') AS decompressed_blocks,
        (SELECT sum(value) FROM system.metrics WHERE metric = 'MarkCacheBytes') AS mark_cache_bytes;

    -- A read of one range, twice, then a read of many ranges all over the table, twice.
    SYSTEM CLEAR MARK CACHE;
    INSERT INTO checkpoints SELECT 'compressed start', * FROM checkpoint;
    SELECT k, s FROM marks_compressed WHERE k = 12345;
    INSERT INTO checkpoints SELECT 'compressed range 1', * FROM checkpoint;
    SELECT k, s FROM marks_compressed WHERE k = 12345;
    INSERT INTO checkpoints SELECT 'compressed range 2', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_compressed WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'compressed many 1', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_compressed WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'compressed many 2', * FROM checkpoint;

    SYSTEM CLEAR MARK CACHE;
    INSERT INTO checkpoints SELECT 'plain start', * FROM checkpoint;
    SELECT k, s FROM marks_plain WHERE k = 12345;
    INSERT INTO checkpoints SELECT 'plain range 1', * FROM checkpoint;
    SELECT k, s FROM marks_plain WHERE k = 12345;
    INSERT INTO checkpoints SELECT 'plain range 2', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_plain WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'plain many 1', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_plain WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'plain many 2', * FROM checkpoint;

    -- The read of many ranges with no marks in the cache: it decodes every block of the marks files.
    SYSTEM CLEAR MARK CACHE;
    INSERT INTO checkpoints SELECT 'compressed cold start', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_compressed WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'compressed cold many', * FROM checkpoint;
    SYSTEM CLEAR MARK CACHE;
    INSERT INTO checkpoints SELECT 'plain cold start', * FROM checkpoint;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_plain WHERE k IN (SELECT number * 99 FROM numbers(1010));
    INSERT INTO checkpoints SELECT 'plain cold many', * FROM checkpoint;

    -- The same read from several threads. One of them decodes the rest of the file and bit-packs all marks,
    -- while the others read the marks that are already decoded: the cache has to get the bit-packed marks anyway.
    SYSTEM CLEAR MARK CACHE;
    SELECT sum(k), sum(cityHash64(s)) FROM marks_compressed WHERE k IN (SELECT number * 99 FROM numbers(1010))
    SETTINGS max_threads = 8, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;
    INSERT INTO checkpoints SELECT 'compressed parallel many', * FROM checkpoint;

    SYSTEM CLEAR MARK CACHE;
    SELECT sum(cityHash64(v)) FROM marks_small_blocks_compressed;
    INSERT INTO checkpoints SELECT 'small blocks compressed', * FROM checkpoint;
    SYSTEM CLEAR MARK CACHE;
    SELECT sum(cityHash64(v)) FROM marks_small_blocks_plain;
    INSERT INTO checkpoints SELECT 'small blocks plain', * FROM checkpoint;

    WITH
        (SELECT mapFromArrays(groupArray(step), groupArray(decompressed_blocks)) FROM checkpoints) AS blocks,
        (SELECT mapFromArrays(groupArray(step), groupArray(mark_cache_bytes)) FROM checkpoints) AS bytes,
        -- The decompressed blocks of marks in every step.
        (blocks['compressed range 1'] - blocks['compressed start']) - (blocks['plain range 1'] - blocks['plain start']) AS range_1,
        (blocks['compressed range 2'] - blocks['compressed range 1']) - (blocks['plain range 2'] - blocks['plain range 1']) AS range_2,
        (blocks['compressed many 1'] - blocks['compressed range 2']) - (blocks['plain many 1'] - blocks['plain range 2']) AS many_1,
        (blocks['compressed many 2'] - blocks['compressed many 1']) - (blocks['plain many 2'] - blocks['plain many 1']) AS many_2,
        (blocks['compressed cold many'] - blocks['compressed cold start']) - (blocks['plain cold many'] - blocks['plain cold start']) AS cold_many
    SELECT check.1 AS name, check.2 AS ok, if(ok, [], check.3) AS numbers_if_not_ok
    FROM
    (
        SELECT arrayJoin([
            ('A read of one range decodes a few blocks of marks',
                range_1 > 0 AND range_1 * 4 < cold_many, [range_1, cold_many]),
            ('A repeated read decodes nothing',
                range_2 = 0 AND many_2 = 0, [range_2, many_2]),
            ('Every block is decoded once',
                range_1 + many_1 = cold_many, [range_1, many_1, cold_many]),
            ('Marks decoded on demand take less memory than all marks',
                bytes['compressed range 1'] > 0 AND bytes['compressed range 1'] < bytes['plain range 1'],
                [toInt64(bytes['compressed range 1']), toInt64(bytes['plain range 1'])]),
            ('Completely decoded marks take the same memory as uncompressed marks',
                bytes['compressed many 1'] = bytes['plain many 1'] AND bytes['compressed cold many'] = bytes['plain cold many'],
                [toInt64(bytes['compressed many 1']), toInt64(bytes['plain many 1']),
                    toInt64(bytes['compressed cold many']), toInt64(bytes['plain cold many'])]),
            ('Marks decoded by several threads take the same memory as uncompressed marks',
                bytes['compressed parallel many'] = bytes['plain cold many'],
                [toInt64(bytes['compressed parallel many']), toInt64(bytes['plain cold many'])]),
            ('A compressed file larger than the bit-packed marks is not kept',
                bytes['small blocks compressed'] = bytes['small blocks plain'],
                [toInt64(bytes['small blocks compressed']), toInt64(bytes['small blocks plain'])])
        ]) AS check
    );
"
done
