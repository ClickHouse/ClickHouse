-- Tags: no-random-settings, no-random-merge-tree-settings, no-msan
-- no-random-settings, no-random-merge-tree-settings: EXPLAIN output may differ with random settings.

-- Primary key pruning on tables with reverse-sorted key columns must never drop granules that
-- contain matching rows. The shapes below are the tricky ones: a condition that bounds a DESC
-- column from below while another key column also participates, mark-range boundaries where an
-- earlier key column changes between marks, NULLs (stored physically first on a DESC column),
-- parts without a final mark (non-adaptive granularity), key columns not loaded in the in-memory
-- index, and key columns skipped by the sparse analysis. The core queries run through both index
-- analysis paths (use_lightweight_primary_key_index_analysis 1 and 0), and every query has an
-- EXPLAIN companion pinning the pruning decision (Parts/Granules), not only the result.

SET explain_query_plan_default = 'legacy';

-- { echo }

SELECT 'equality on both key columns, DESC Enum second';
DROP TABLE IF EXISTS t_enum_rev;
CREATE TABLE t_enum_rev (g String, r Enum8('poor' = 1, 'ok' = 2, 'great' = 3))
ENGINE = MergeTree ORDER BY (g, r DESC) SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_enum_rev VALUES ('manual', 'ok'), ('manual', 'poor'), ('novel', 'great'), ('novel', 'great');
SELECT count() FROM t_enum_rev WHERE g = 'novel' AND r = 'great' SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_enum_rev WHERE g = 'novel' AND r = 'great' SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_enum_rev WHERE g = 'novel' AND r = 'great' SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_enum_rev WHERE g = 'novel' AND r = 'great' SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_enum_rev;

SELECT 'bounds on the DESC column in each direction';
DROP TABLE IF EXISTS t_str_int;
CREATE TABLE t_str_int (g String, r Int8)
ENGINE = MergeTree ORDER BY (g, r DESC) SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_str_int VALUES ('manual', 2), ('manual', 1), ('novel', 3), ('novel', 3);
SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'novel' AND r >= 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'novel' AND r >= 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'novel' AND r <= 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'novel' AND r <= 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g >= 'novel' AND r = 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g >= 'novel' AND r = 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'manual' AND r > 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'manual' AND r > 1 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'manual' AND r = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'manual' AND r = 1 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 2;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_str_int WHERE g = 'novel' AND r = 2 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_str_int;

SELECT 'DESC column first';
DROP TABLE IF EXISTS t_rev_first;
CREATE TABLE t_rev_first (r Int8, g String)
ENGINE = MergeTree ORDER BY (r DESC, g) SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_rev_first VALUES (2, 'manual'), (1, 'manual'), (3, 'novel'), (3, 'zzz');
SELECT count() FROM t_rev_first WHERE r = 3 AND g = 'novel' SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_rev_first WHERE r = 3 AND g = 'novel' SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_rev_first WHERE r = 3 AND g = 'novel' SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_rev_first WHERE r = 3 AND g = 'novel' SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_rev_first WHERE r = 1 AND g = 'manual';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_rev_first WHERE r = 1 AND g = 'manual' SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_rev_first WHERE r >= 2 AND g >= 'a';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_rev_first WHERE r >= 2 AND g >= 'a' SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_rev_first WHERE r = 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_rev_first WHERE r = 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_rev_first;

SELECT 'two DESC columns';
DROP TABLE IF EXISTS t_both_rev;
CREATE TABLE t_both_rev (a UInt8, b UInt8)
ENGINE = MergeTree ORDER BY (a DESC, b DESC) SETTINGS index_granularity = 2, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_both_rev SELECT 1 + intDiv(number, 3), 1 + number % 3 FROM numbers(9);
SELECT count() FROM t_both_rev WHERE a = 2 AND b = 2 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_both_rev WHERE a = 2 AND b = 2 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_both_rev WHERE a = 2 AND b = 2 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_both_rev WHERE a = 2 AND b = 2 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_both_rev WHERE a = 2 AND b >= 2;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_both_rev WHERE a = 2 AND b >= 2 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_both_rev WHERE a >= 2 AND b <= 2;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_both_rev WHERE a >= 2 AND b <= 2 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_both_rev;

SELECT 'NULLs sit physically first on a DESC column';
DROP TABLE IF EXISTS t_null;
CREATE TABLE t_null (g String, r Nullable(Int8))
ENGINE = MergeTree ORDER BY (g, r DESC)
SETTINGS allow_nullable_key = 1, index_granularity = 2, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_null VALUES ('a', NULL), ('a', 5), ('a', 3), ('b', NULL), ('b', NULL), ('b', 7);
SELECT count() FROM t_null WHERE g = 'b' AND r = 7 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'b' AND r = 7 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE g = 'b' AND r = 7 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'b' AND r = 7 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE g = 'a' AND r >= 4;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'a' AND r >= 4 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE g = 'b' AND r IS NULL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'b' AND r IS NULL SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE g = 'b' AND r IS NOT NULL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'b' AND r IS NOT NULL SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE g = 'a' AND r IS NOT NULL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE g = 'a' AND r IS NOT NULL SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_null WHERE r IS NULL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_null WHERE r IS NULL SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_null;

SELECT 'binary search over many granules';
DROP TABLE IF EXISTS t_big;
CREATE TABLE t_big (g UInt32, r UInt32)
ENGINE = MergeTree ORDER BY (g, r DESC) SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_big SELECT number % 10, 1000 - number FROM numbers(1000);
SELECT count() FROM t_big WHERE g = 5 AND r = 995 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r = 995 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r = 995 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r = 995 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r = 945 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r = 945 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r = 945 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r = 945 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r >= 900;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r >= 900 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r BETWEEN 500 AND 600;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r BETWEEN 500 AND 600 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 9 AND r < 100;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 9 AND r < 100 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE r = 995;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE r = 995 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND toInt64(r) >= 900;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND toInt64(r) >= 900 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_big WHERE g = 5 AND r IN (995, 5, 123);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_big WHERE g = 5 AND r IN (995, 5, 123) SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_big;

SELECT 'part without a final mark';
DROP TABLE IF EXISTS t_nofinal;
CREATE TABLE t_nofinal (g UInt8, r UInt8)
ENGINE = MergeTree ORDER BY (g, r DESC)
SETTINGS index_granularity = 3, index_granularity_bytes = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nofinal SELECT 1 + intDiv(number, 5), 5 - number % 5 FROM numbers(10);
SELECT count() FROM t_nofinal WHERE g = 2 AND r = 1 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nofinal WHERE g = 2 AND r = 1 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nofinal WHERE g = 2 AND r = 1 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nofinal WHERE g = 2 AND r = 1 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nofinal WHERE g = 2 AND r <= 2;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nofinal WHERE g = 2 AND r <= 2 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nofinal WHERE g = 2 AND r >= 4;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nofinal WHERE g = 2 AND r >= 4 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nofinal WHERE g = 1 AND r = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nofinal WHERE g = 1 AND r = 1 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_nofinal;

SELECT 'middle DESC column not referenced by the filter';
DROP TABLE IF EXISTS t_skip;
CREATE TABLE t_skip (a UInt16, b UInt16, c UInt16)
ENGINE = MergeTree ORDER BY (a, b DESC, c) SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_skip SELECT intDiv(number, 100), 9 - intDiv(number % 100, 10), number % 10 FROM numbers(1000);
SELECT count() FROM t_skip WHERE a = 5 AND c = 7 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_skip WHERE a = 5 AND c = 7 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_skip WHERE a = 5 AND c = 7 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_skip WHERE a = 5 AND c = 7 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_skip WHERE a = 5 AND b = 3 AND c = 7;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_skip WHERE a = 5 AND b = 3 AND c = 7 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_skip WHERE a = 5 AND b >= 8 AND c <= 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_skip WHERE a = 5 AND b >= 8 AND c <= 1 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_skip WHERE a = 5 AND b = 3 AND c >= 8;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_skip WHERE a = 5 AND b = 3 AND c >= 8 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_skip;

SELECT 'DESC key column not loaded in the in-memory index';
DROP TABLE IF EXISTS t_unloaded;
CREATE TABLE t_unloaded (a UInt16, b UInt16, c UInt16)
ENGINE = MergeTree ORDER BY (a, b DESC, c)
SETTINGS index_granularity = 4,
         primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.01, primary_key_max_suffix_bytes_to_keep_in_memory = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_unloaded SELECT intDiv(number, 100), 9 - intDiv(number % 100, 10), number % 10 FROM numbers(1000);
SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_unloaded WHERE (a = 5 AND b >= 8) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b >= 8) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_unloaded WHERE (a = 5 AND b >= 8) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b >= 8) OR a >= 100 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3 AND c = 7) OR a >= 100;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b = 3 AND c = 7) OR a >= 100 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_unloaded WHERE (a = 5 AND b <= 1) OR a >= 100;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_unloaded WHERE (a = 5 AND b <= 1) OR a >= 100 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_unloaded;

SELECT 'explicit PRIMARY KEY clause inherits ORDER BY directions';
DROP TABLE IF EXISTS t_explicit_pk;
CREATE TABLE t_explicit_pk (g String, r Int8)
ENGINE = MergeTree ORDER BY (g, r DESC) PRIMARY KEY (g, r) SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_explicit_pk VALUES ('manual', 2), ('manual', 1), ('novel', 3), ('novel', 3);
SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r = 3 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r >= 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_explicit_pk WHERE g = 'novel' AND r >= 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_explicit_pk;

SELECT 'ascending control';
DROP TABLE IF EXISTS t_asc;
CREATE TABLE t_asc (g String, r Int8) ENGINE = MergeTree ORDER BY (g, r) SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_asc VALUES ('manual', 2), ('manual', 1), ('novel', 3), ('novel', 3);
SELECT count() FROM t_asc WHERE g = 'novel' AND r = 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_asc WHERE g = 'novel' AND r = 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_asc;

SELECT 'NaN runs in a float key column form mark boundaries';
SET allow_suspicious_primary_key = 1;
DROP TABLE IF EXISTS t_nan;
CREATE TABLE t_nan (g UInt32, r Float64)
ENGINE = MergeTree ORDER BY (g, r DESC) SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nan VALUES (1, 0/0), (1, 0/0), (1, 5), (1, 3), (2, 0/0), (2, 7);
SELECT count() FROM t_nan WHERE g = 1 AND r >= 4 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan WHERE g = 1 AND r >= 4 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan WHERE g = 1 AND r >= 4 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan WHERE g = 1 AND r >= 4 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan WHERE g = 1 AND r = 5;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan WHERE g = 1 AND r = 5 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan WHERE g = 1 AND r <= 3;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan WHERE g = 1 AND r <= 3 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan WHERE g = 2;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan WHERE g = 2 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan WHERE g = 1 AND isNaN(r);
DROP TABLE t_nan;

DROP TABLE IF EXISTS t_nan_asc;
CREATE TABLE t_nan_asc (g UInt32, r Float64)
ENGINE = MergeTree ORDER BY (g, r) SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nan_asc VALUES (1, 3), (1, 5), (1, 0/0), (1, 0/0), (2, 7), (2, 0/0);
SELECT count() FROM t_nan_asc WHERE g = 1 AND r = 5 SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan_asc WHERE g = 1 AND r = 5 SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan_asc WHERE g = 1 AND r = 5 SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan_asc WHERE g = 1 AND r = 5 SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan_asc WHERE g = 1 AND r >= 4;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan_asc WHERE g = 1 AND r >= 4 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan_asc WHERE g = 2 AND r = 7;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_nan_asc WHERE g = 2 AND r = 7 SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_nan_asc WHERE g = 1 AND isNaN(r);
DROP TABLE t_nan_asc;

SELECT 'realistic ranges across merged parts';
-- Several inserts merged with FINAL exercise the merge path writing reverse-sorted keys, and the
-- per-group time ranges are nested (the middle group is denser and wider), so range conditions cut
-- granule boundaries at different positions in every group. The ground truth countIf scans without
-- using the primary key, so its value must literally equal the indexed counts below it.
DROP TABLE IF EXISTS t_ranges;
CREATE TABLE t_ranges (org String, dt DateTime('UTC'), id UInt64)
ENGINE = MergeTree ORDER BY (org, dt DESC, id) SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_ranges SELECT 'org_a', toDateTime('2026-06-01', 'UTC') + intDiv(number * 2592000, 2000), number FROM numbers(2000);
INSERT INTO t_ranges SELECT 'org_m', toDateTime('2026-06-01', 'UTC') + intDiv(number * 2592000, 8000), number FROM numbers(8000);
INSERT INTO t_ranges SELECT 'org_z', toDateTime('2026-06-10', 'UTC') + intDiv(number * 1814400, 2000), number FROM numbers(2000);
OPTIMIZE TABLE t_ranges FINAL;
SELECT countIf(org = 'org_m' AND dt > toDateTime('2026-06-20', 'UTC')) FROM t_ranges;
SELECT count() FROM t_ranges WHERE org = 'org_m' AND dt > toDateTime('2026-06-20', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_m' AND dt > toDateTime('2026-06-20', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_ranges WHERE org = 'org_m' AND dt > toDateTime('2026-06-20', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_m' AND dt > toDateTime('2026-06-20', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT countIf(org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC')) FROM t_ranges;
SELECT count() FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT count() FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') SETTINGS use_lightweight_primary_key_index_analysis = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT countIf(org = 'org_z' AND dt > toDateTime('2026-06-28', 'UTC')) FROM t_ranges;
SELECT count() FROM t_ranges WHERE org = 'org_z' AND dt > toDateTime('2026-06-28', 'UTC');
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_z' AND dt > toDateTime('2026-06-28', 'UTC') SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT countIf(org = 'org_z' AND dt < toDateTime('2026-06-10', 'UTC')) FROM t_ranges;
SELECT count() FROM t_ranges WHERE org = 'org_z' AND dt < toDateTime('2026-06-10', 'UTC');
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_ranges WHERE org = 'org_z' AND dt < toDateTime('2026-06-10', 'UTC') SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
-- Reading in order with a limit must see the same rows the index analysis selects.
SELECT dt, id FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') ORDER BY org, dt DESC, id LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT dt, id FROM t_ranges WHERE org = 'org_a' AND dt < toDateTime('2026-06-05', 'UTC') ORDER BY org, dt DESC, id LIMIT 3 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
SELECT dt, id FROM t_ranges WHERE org = 'org_z' AND dt > toDateTime('2026-06-28', 'UTC') ORDER BY org, dt DESC, id LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT dt, id FROM t_ranges WHERE org = 'org_z' AND dt > toDateTime('2026-06-28', 'UTC') ORDER BY org, dt DESC, id LIMIT 3 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Search Algorithm%';
DROP TABLE t_ranges;
