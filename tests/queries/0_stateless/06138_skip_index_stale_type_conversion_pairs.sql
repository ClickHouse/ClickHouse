-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- no-random-merge-tree-settings: every case pins index_granularity so the granule counts are stable.
-- no-parallel-replicas: EXPLAIN output differs for parallel replicas (an extra per-node Granules
-- block).
-- Cases 38-42 of the series started in 04165_skip_index_stale_type_after_alter: the TYPE PAIRS that
-- isRepresentationPreservingConversion (src/Storages/MergeTree/MergeTreeIndices.cpp) decides on once
-- a part's own column type differs from the type the metadata declares. Cases 7-8 there pin one
-- allow-list row (Date -> UInt16) and a bare Enum8 extension, cases 26-29 of
-- 04871_skip_index_stale_type_subcolumns pin the LowCardinality framing. What is left, and what these
-- cases pin, is the two enum rows of the allow-list, an enum extension under a wrapper, and a wrapper
-- that only one of the two types has.
-- Expected behaviour: docs/reference/statements/alter/column.mdx -- "Some type changes are
-- metadata-only because their on-disk representation is unchanged. These include extending an enum
-- [...]; the same rule applies recursively inside Array and Nullable types", and, for the pairs that
-- must be refused, "values are converted as if the toType functions were applied to them": the read
-- converts but the granule does not, so a granule kept across such a change decodes the old bytes
-- under the new type.

SET mutations_sync = 0, alter_sync = 0;
-- Statistics part pruning is an independent mechanism that can drop a whole part before any index
-- is read, which would make these assertions measure something other than the skip index.
SET use_statistics_for_part_pruning = 0;
-- The query condition cache is keyed on the condition rather than on the index, so a verdict cached
-- by the indexed statement of a case would answer its use_skip_indexes = 0 cross-check too.
SET use_query_condition_cache = 0;
-- The granule counts below are the ones index analysis reports, and the read-time path is randomized.
SET use_skip_indexes_on_data_read = 0;

SELECT '-- 38. Enum8 -> Int8, the allow-list row in its part-side -> metadata-side orientation';
DROP TABLE IF EXISTS t_keep_enum8_int8;
CREATE TABLE t_keep_enum8_int8 (k UInt64, e Enum8('a' = 1, 'b' = 2), INDEX idx e TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4;
INSERT INTO t_keep_enum8_int8 SELECT number, if(number < 4, 'a', 'b') FROM numbers(64);
SYSTEM STOP MERGES t_keep_enum8_int8;
ALTER TABLE t_keep_enum8_int8 MODIFY COLUMN e Int8;
-- No mutation is created, so the part still holds the Enum8 bytes an Int8 read reinterprets.
SELECT count() FROM system.mutations WHERE table = 't_keep_enum8_int8' AND database = currentDatabase();
-- One granule holds 'a' = 1, so a granule kept and read as Int8 prunes the other 15.
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_keep_enum8_int8 WHERE e = 1) WHERE explain ILIKE '%Granules: 1/16%';
SELECT count() FROM t_keep_enum8_int8 WHERE e = 1;
SELECT count() FROM t_keep_enum8_int8 WHERE e = 1 SETTINGS use_skip_indexes = 0;

SELECT '-- 39. Enum16 -> Int16, the same for the wider enum';
DROP TABLE IF EXISTS t_keep_enum16_int16;
CREATE TABLE t_keep_enum16_int16 (k UInt64, e Enum16('a' = 1, 'b' = 2), INDEX idx e TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4;
INSERT INTO t_keep_enum16_int16 SELECT number, if(number < 4, 'a', 'b') FROM numbers(64);
SYSTEM STOP MERGES t_keep_enum16_int16;
ALTER TABLE t_keep_enum16_int16 MODIFY COLUMN e Int16;
SELECT count() FROM system.mutations WHERE table = 't_keep_enum16_int16' AND database = currentDatabase();
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_keep_enum16_int16 WHERE e = 1) WHERE explain ILIKE '%Granules: 1/16%';
SELECT count() FROM t_keep_enum16_int16 WHERE e = 1;
SELECT count() FROM t_keep_enum16_int16 WHERE e = 1 SETTINGS use_skip_indexes = 0;

SELECT '-- 40. extending an enum under a shared Nullable wrapper: the nested pair decides';
DROP TABLE IF EXISTS t_keep_nullable_enum8;
CREATE TABLE t_keep_nullable_enum8 (k UInt64, e Nullable(Enum8('a' = 1, 'b' = 2)), INDEX idx e TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4;
INSERT INTO t_keep_nullable_enum8 SELECT number, if(number < 4, 'a', if(number < 8, NULL, 'b')) FROM numbers(64);
SYSTEM STOP MERGES t_keep_nullable_enum8;
ALTER TABLE t_keep_nullable_enum8 MODIFY COLUMN e Nullable(Enum8('a' = 1, 'b' = 2, 'c' = 3));
SELECT count() FROM system.mutations WHERE table = 't_keep_nullable_enum8' AND database = currentDatabase();
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_keep_nullable_enum8 WHERE e = 'a') WHERE explain ILIKE '%Granules: 1/16%';
SELECT count() FROM t_keep_nullable_enum8 WHERE e = 'a';
SELECT count() FROM t_keep_nullable_enum8 WHERE e = 'a' SETTINGS use_skip_indexes = 0;

SELECT '-- 41. dropping the Nullable wrapper is a framing change, so it must refuse';
-- The granule holds a null map plus values; read as a bare Int8 those bytes are not values at all.
-- The result alone would also pass if the index were used and merely happened not to misprune this
-- value, so assert the index was refused: no granule is dropped.
DROP TABLE IF EXISTS t_stale_nullable_dropped;
CREATE TABLE t_stale_nullable_dropped (k UInt64, n Nullable(Int8), INDEX idx n TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4;
INSERT INTO t_stale_nullable_dropped SELECT number, if(number < 4, 1, 2) FROM numbers(64);
SYSTEM STOP MERGES t_stale_nullable_dropped;
ALTER TABLE t_stale_nullable_dropped MODIFY COLUMN n Int8 DEFAULT 0;
KILL MUTATION WHERE table = 't_stale_nullable_dropped' AND database = currentDatabase() FORMAT Null;
SELECT count() FROM system.mutations WHERE table = 't_stale_nullable_dropped' AND database = currentDatabase();
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_stale_nullable_dropped WHERE n = 1) WHERE explain ILIKE '%Granules: 1/16%';
SELECT count() FROM t_stale_nullable_dropped WHERE n = 1;
SELECT count() FROM t_stale_nullable_dropped WHERE n = 1 SETTINGS use_skip_indexes = 0;

SELECT '-- 42. an Array whose new type is not an Array at all must refuse for the same reason';
DROP TABLE IF EXISTS t_stale_array_string;
CREATE TABLE t_stale_array_string (k UInt64, a Array(Int8), INDEX idx a TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4;
INSERT INTO t_stale_array_string SELECT number, if(number < 4, [1, 2], [3, 4]) FROM numbers(64);
SYSTEM STOP MERGES t_stale_array_string;
ALTER TABLE t_stale_array_string MODIFY COLUMN a String;
KILL MUTATION WHERE table = 't_stale_array_string' AND database = currentDatabase() FORMAT Null;
SELECT count() FROM system.mutations WHERE table = 't_stale_array_string' AND database = currentDatabase();
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_stale_array_string WHERE a = '[1,2]') WHERE explain ILIKE '%Granules: 1/16%';
-- The rows the read converts to '[1,2]' are still there, so the conversion and the refusal agree.
SELECT count() FROM t_stale_array_string WHERE a = '[1,2]';
SELECT count() FROM t_stale_array_string WHERE a = '[1,2]' SETTINGS use_skip_indexes = 0;

DROP TABLE t_keep_enum8_int8;
DROP TABLE t_keep_enum16_int16;
DROP TABLE t_keep_nullable_enum8;
DROP TABLE t_stale_nullable_dropped;
DROP TABLE t_stale_array_string;
