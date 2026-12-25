-- Below `min_bytes_for_declared_zstd_tail` the final `ZSTD` of a declared codec is written as `LZ4`, unless a source part already has the `ZSTD`.

SET mutations_sync = 2;
SET optimize_throw_if_noop = 1;

DROP TABLE IF EXISTS t_zstd_tail;
DROP TABLE IF EXISTS t_zstd_tail_as_written;
DROP VIEW IF EXISTS tails;

CREATE TABLE t_zstd_tail
(
    id UInt64 CODEC(Delta, ZSTD(3)),
    lone String CODEC(ZSTD(5)),
    lz4 UInt64 CODEC(Delta, LZ4),
    undeclared UInt64
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_declared_zstd_tail = '1Gi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = '', default_compression_codec = '',
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 0,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 1,
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1; -- only `OPTIMIZE` merges

CREATE VIEW tails AS
SELECT column, arraySort(groupUniqArrayArray(mapKeys(codec_block_counts))) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_zstd_tail)
WHERE column NOT LIKE '\\_%' -- `_block_number` and `_block_offset`
GROUP BY column ORDER BY column;

SELECT '-- Two inserted parts';
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000, 1000);
SELECT * FROM tails;

SELECT '-- A vertical merge';
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- A mutation of one column';
ALTER TABLE t_zstd_tail UPDATE lone = concat(lone, 'x') WHERE 1;
SELECT * FROM tails;

SELECT '-- A mutation of all columns';
ALTER TABLE t_zstd_tail DELETE WHERE id = 1;
SELECT * FROM tails;

SELECT '-- A horizontal merge after the part was loaded from disk';
DETACH TABLE t_zstd_tail;
ATTACH TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING enable_vertical_merge_algorithm = 0;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- The merge reaches the threshold';
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- Below the threshold again: two merges';
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi';
OPTIMIZE TABLE t_zstd_tail FINAL;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- A merge with a new part';
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(2000, 1000);
SELECT * FROM tails;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- Both mutations';
ALTER TABLE t_zstd_tail UPDATE lone = concat(lone, 'x') WHERE 1;
ALTER TABLE t_zstd_tail DELETE WHERE id = 2;
SELECT * FROM tails;

SELECT '-- A mutation of one column reaches the threshold, then a merge below it';
TRUNCATE TABLE t_zstd_tail;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
ALTER TABLE t_zstd_tail UPDATE lone = concat(lone, 'x') WHERE 1;
SELECT * FROM tails;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi';
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

SELECT '-- A mutation that only recalculates the TTL of a compact part writes no data, so the part keeps its codecs above the threshold';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_wide_part = '10Gi', materialize_ttl_recalculate_only = 1;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
ALTER TABLE t_zstd_tail MODIFY TTL toDateTime(undeclared, 'UTC') + INTERVAL 130 YEAR SETTINGS materialize_ttl_after_modify = 1;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_zstd_tail' AND command LIKE '%MATERIALIZE TTL%' AND is_done;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi', min_bytes_for_wide_part = 0;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;
ALTER TABLE t_zstd_tail REMOVE TTL;

SELECT '-- A merge with an empty part';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING remove_empty_parts = 0;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
ALTER TABLE t_zstd_tail DELETE WHERE 1;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
SELECT countIf(rows = 0) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_zstd_tail' AND active;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;
ALTER TABLE t_zstd_tail RESET SETTING remove_empty_parts;

SELECT '-- Compact parts: with LZ4 and with the declared codecs';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_wide_part = '10Gi';
CREATE TEMPORARY TABLE compact_sizes (tail String, type String, bytes UInt64);
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(100000);
INSERT INTO compact_sizes SELECT 'LZ4', part_type, data_compressed_bytes FROM system.parts WHERE database = currentDatabase() AND table = 't_zstd_tail' AND active AND rows > 0;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_wide_part = 0;
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;

TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_wide_part = '10Gi', min_bytes_for_declared_zstd_tail = 0;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(100000);
INSERT INTO compact_sizes SELECT 'ZSTD', part_type, data_compressed_bytes FROM system.parts WHERE database = currentDatabase() AND table = 't_zstd_tail' AND active AND rows > 0;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_wide_part = 0, min_bytes_for_declared_zstd_tail = '1Gi';
OPTIMIZE TABLE t_zstd_tail FINAL;
SELECT * FROM tails;
SELECT groupUniqArray(type), argMax(tail, bytes) FROM compact_sizes;

SELECT '-- The setting is 0';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = 0;
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
SELECT * FROM tails;

SELECT '-- `default_compression_codec` is set';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi', default_compression_codec = 'LZ4';
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
SELECT * FROM tails;

SELECT '-- The table has a TTL with RECOMPRESS';
TRUNCATE TABLE t_zstd_tail;
ALTER TABLE t_zstd_tail MODIFY SETTING default_compression_codec = '';
ALTER TABLE t_zstd_tail MODIFY TTL toDateTime(undeclared, 'UTC') + INTERVAL 130 YEAR RECOMPRESS CODEC(ZSTD(1));
INSERT INTO t_zstd_tail SELECT number, toString(number), number, number FROM numbers(1000);
SELECT * FROM tails;

SELECT '-- Codecs that are stored as written: below the threshold, then at the threshold';
CREATE TABLE t_zstd_tail_as_written
(
    id UInt64,
    tuple Tuple(UInt32, UInt64) CODEC(Delta, zstd),
    first_string String CODEC(FirstApplicable(T64, ZSTD(3))),
    first_number UInt64 CODEC(FirstApplicable(Multiple(T64, zstd(3)), ZSTD(3)))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_declared_zstd_tail = '1Gi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = '', default_compression_codec = '',
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 0,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 1,
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_zstd_tail_as_written SELECT number, (number, number), toString(number), number FROM numbers(1000);
SELECT column, arraySort(groupUniqArrayArray(mapKeys(codec_block_counts))) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_zstd_tail_as_written)
WHERE column NOT LIKE '\\_%'
GROUP BY column ORDER BY column;
ALTER TABLE t_zstd_tail_as_written MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
OPTIMIZE TABLE t_zstd_tail_as_written FINAL;
SELECT column, arraySort(groupUniqArrayArray(mapKeys(codec_block_counts))) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_zstd_tail_as_written)
WHERE column NOT LIKE '\\_%'
GROUP BY column ORDER BY column;
DROP TABLE t_zstd_tail_as_written;

DROP VIEW tails;
DROP TABLE t_zstd_tail;
