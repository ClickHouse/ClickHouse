-- A patch part stores a subcolumn of the sorting key as a column of its own. A Compact patch part without
-- marks for substreams must read it as that column, not as a part of the column it is a subcolumn of.

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;

DROP TABLE IF EXISTS t_lwu_compact_key_json;
DROP TABLE IF EXISTS t_lwu_compact_key_array;
DROP TABLE IF EXISTS t_lwu_compact_key_tuple;

CREATE TABLE t_lwu_compact_key_json (k JSON(a.b Int64), v UInt64)
ENGINE = MergeTree ORDER BY k.a.b
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', index_granularity = 64,
    min_bytes_for_wide_part = '1G', write_marks_for_substreams_in_compact_parts = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- Most of the arrays are empty, so their sizes have the sparse serialization.
CREATE TABLE t_lwu_compact_key_array (k Array(UInt32), v UInt64)
ENGINE = MergeTree ORDER BY k.size0
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', index_granularity = 64,
    min_bytes_for_wide_part = '1G', write_marks_for_substreams_in_compact_parts = 0, ratio_of_defaults_for_sparse_serialization = 0.5;

CREATE TABLE t_lwu_compact_key_tuple (k Tuple(a String, b LowCardinality(String)), v UInt64)
ENGINE = MergeTree ORDER BY k.a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', index_granularity = 64,
    min_bytes_for_wide_part = '1G', write_marks_for_substreams_in_compact_parts = 0, ratio_of_defaults_for_sparse_serialization = 1;

SYSTEM STOP MERGES t_lwu_compact_key_json;
SYSTEM STOP MERGES t_lwu_compact_key_array;
SYSTEM STOP MERGES t_lwu_compact_key_tuple;

INSERT INTO t_lwu_compact_key_json SELECT '{"a":{"b":' || toString(number % 7) || '}}', number FROM numbers(1000);
INSERT INTO t_lwu_compact_key_array SELECT if(number % 50 = 0, [1, 2], []), number FROM numbers(1000);
INSERT INTO t_lwu_compact_key_tuple SELECT ('a' || toString(number % 7), 'b' || toString(number % 3)), number FROM numbers(1000);

UPDATE t_lwu_compact_key_json SET v = v + 1000000 WHERE v % 2 = 0;
UPDATE t_lwu_compact_key_array SET v = v + 1000000 WHERE v % 2 = 0;
UPDATE t_lwu_compact_key_tuple SET v = v + 1000000 WHERE v % 2 = 0;

SELECT DISTINCT table, column, serialization_kind, part_type
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 't\_lwu\_compact\_key\_%' AND active AND startsWith(name, 'patch') AND startsWith(column, 'k')
ORDER BY table;

SELECT 'json', count(), sum(v), sum(k.a.b) FROM t_lwu_compact_key_json;
SELECT 'array', count(), sum(v), sum(k.size0) FROM t_lwu_compact_key_array;
SELECT 'tuple', count(), sum(v), uniqExact(k) FROM t_lwu_compact_key_tuple;

SYSTEM START MERGES t_lwu_compact_key_json;
SYSTEM START MERGES t_lwu_compact_key_array;
SYSTEM START MERGES t_lwu_compact_key_tuple;

OPTIMIZE TABLE t_lwu_compact_key_json FINAL;
OPTIMIZE TABLE t_lwu_compact_key_array FINAL;
OPTIMIZE TABLE t_lwu_compact_key_tuple FINAL;

SET apply_patch_parts = 0;
SELECT 'json merged', count(), sum(v), sum(k.a.b) FROM t_lwu_compact_key_json;
SELECT 'array merged', count(), sum(v), sum(k.size0) FROM t_lwu_compact_key_array;
SELECT 'tuple merged', count(), sum(v), uniqExact(k) FROM t_lwu_compact_key_tuple;

DROP TABLE t_lwu_compact_key_json;
DROP TABLE t_lwu_compact_key_array;
DROP TABLE t_lwu_compact_key_tuple;
