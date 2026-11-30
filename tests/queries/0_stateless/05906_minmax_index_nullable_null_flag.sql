-- With `minmax_index_store_null_flag = 1` a minmax index on a Nullable column stores the bounds of the
-- non-NULL values and a NULL flag per granule, so it skips granules that contain NULL. Issue #134135.

SET use_query_condition_cache = 0;
SET use_skip_indexes_on_data_read = 0;
SET optimize_trivial_count_query = 0;
SET mutations_sync = 2;
SET use_skip_indexes_for_disjunctions = 1;

DROP TABLE IF EXISTS t_flag_0;
DROP TABLE IF EXISTS t_flag_1;

CREATE TABLE t_flag_0 (k UInt64, a UInt64, b Nullable(UInt64), INDEX ia a TYPE minmax, INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, minmax_index_store_null_flag = 0;

CREATE TABLE t_flag_1 (k UInt64, a UInt64, b Nullable(UInt64), INDEX ia a TYPE minmax, INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, minmax_index_store_null_flag = 1;

-- Every granule has a NULL.
INSERT INTO t_flag_0 SELECT number, number, if(number % 100 = 0, NULL, number) FROM numbers(100000);
INSERT INTO t_flag_1 SELECT number, number, if(number % 100 = 0, NULL, number) FROM numbers(100000);
OPTIMIZE TABLE t_flag_0 FINAL;
OPTIMIZE TABLE t_flag_1 FINAL;

SELECT 'Setting off: the NULL in each granule hides its upper bound';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_0 WHERE b = 5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT 'Setting on';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b = 5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b > 99000) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b BETWEEN 30000 AND 30100) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b IN (7001, 42042)) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b IS NULL) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;

SELECT 'Results with and without the index';
SELECT 'b = 5001', (SELECT count() FROM t_flag_1 WHERE b = 5001), (SELECT count() FROM t_flag_1 WHERE b = 5001 SETTINGS use_skip_indexes = 0);
SELECT 'b = 5000', (SELECT count() FROM t_flag_1 WHERE b = 5000), (SELECT count() FROM t_flag_1 WHERE b = 5000 SETTINGS use_skip_indexes = 0);
SELECT 'b > 99000', (SELECT count() FROM t_flag_1 WHERE b > 99000), (SELECT count() FROM t_flag_1 WHERE b > 99000 SETTINGS use_skip_indexes = 0);
SELECT 'b < 150', (SELECT count() FROM t_flag_1 WHERE b < 150), (SELECT count() FROM t_flag_1 WHERE b < 150 SETTINGS use_skip_indexes = 0);
SELECT 'b != 5001', (SELECT count() FROM t_flag_1 WHERE b != 5001), (SELECT count() FROM t_flag_1 WHERE b != 5001 SETTINGS use_skip_indexes = 0);
SELECT 'NOT (b > 150)', (SELECT count() FROM t_flag_1 WHERE NOT (b > 150)), (SELECT count() FROM t_flag_1 WHERE NOT (b > 150) SETTINGS use_skip_indexes = 0);
SELECT 'b BETWEEN', (SELECT count() FROM t_flag_1 WHERE b BETWEEN 30000 AND 30100), (SELECT count() FROM t_flag_1 WHERE b BETWEEN 30000 AND 30100 SETTINGS use_skip_indexes = 0);
SELECT 'b IN (7001, 42042)', (SELECT count() FROM t_flag_1 WHERE b IN (7001, 42042)), (SELECT count() FROM t_flag_1 WHERE b IN (7001, 42042) SETTINGS use_skip_indexes = 0);
SELECT 'b IN (NULL, 7001)', (SELECT count() FROM t_flag_1 WHERE b IN (NULL, 7001) SETTINGS transform_null_in = 1), (SELECT count() FROM t_flag_1 WHERE b IN (NULL, 7001) SETTINGS transform_null_in = 1, use_skip_indexes = 0);
SELECT 'b IS NULL', (SELECT count() FROM t_flag_1 WHERE b IS NULL), (SELECT count() FROM t_flag_1 WHERE b IS NULL SETTINGS use_skip_indexes = 0);
SELECT 'b IS NOT NULL', (SELECT count() FROM t_flag_1 WHERE b IS NOT NULL), (SELECT count() FROM t_flag_1 WHERE b IS NOT NULL SETTINGS use_skip_indexes = 0);
SELECT 'b = 5001 OR b IS NULL', (SELECT count() FROM t_flag_1 WHERE b = 5001 OR b IS NULL), (SELECT count() FROM t_flag_1 WHERE b = 5001 OR b IS NULL SETTINGS use_skip_indexes = 0);
SELECT 'ifNull(b, 0) = 0', (SELECT count() FROM t_flag_1 WHERE ifNull(b, 0) = 0), (SELECT count() FROM t_flag_1 WHERE ifNull(b, 0) = 0 SETTINGS use_skip_indexes = 0);
SELECT 'a = 70000 OR b = 5001', (SELECT count() FROM t_flag_1 WHERE a = 70000 OR b = 5001), (SELECT count() FROM t_flag_1 WHERE a = 70000 OR b = 5001 SETTINGS use_skip_indexes = 0);
SELECT 'a = 70000 OR b > 99990', (SELECT count() FROM t_flag_1 WHERE a = 70000 OR b > 99990), (SELECT count() FROM t_flag_1 WHERE a = 70000 OR b > 99990 SETTINGS use_skip_indexes = 0);
SELECT 'a = 50 OR b IS NULL', (SELECT count() FROM t_flag_1 WHERE a = 50 OR b IS NULL), (SELECT count() FROM t_flag_1 WHERE a = 50 OR b IS NULL SETTINGS use_skip_indexes = 0);
SELECT 'a = 50 OR ifNull(b, 0) = 0', (SELECT count() FROM t_flag_1 WHERE a = 50 OR ifNull(b, 0) = 0), (SELECT count() FROM t_flag_1 WHERE a = 50 OR ifNull(b, 0) = 0 SETTINGS use_skip_indexes = 0);

SELECT 'Two indexes in a disjunction';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE a = 70000 OR b = 5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;

SELECT 'The index is rebuilt when its column is updated';
ALTER TABLE t_flag_1 UPDATE b = b + 1000000 WHERE 1;
SELECT 'b = 1005001', (SELECT count() FROM t_flag_1 WHERE b = 1005001), (SELECT count() FROM t_flag_1 WHERE b = 1005001 SETTINGS use_skip_indexes = 0);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_1 WHERE b = 1005001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_flag_0;
DROP TABLE t_flag_1;

SELECT 'LowCardinality(Nullable(String))';
DROP TABLE IF EXISTS t_flag_lc;
CREATE TABLE t_flag_lc (k UInt64, s LowCardinality(Nullable(String)), INDEX is_ s TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 1;
INSERT INTO t_flag_lc SELECT number, if(number % 100 = 0, NULL, concat('v', leftPad(toString(number), 6, '0'))) FROM numbers(20000);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_lc WHERE s = 'v005001') WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT 's = v005001', (SELECT count() FROM t_flag_lc WHERE s = 'v005001'), (SELECT count() FROM t_flag_lc WHERE s = 'v005001' SETTINGS use_skip_indexes = 0);
SELECT 's IS NULL', (SELECT count() FROM t_flag_lc WHERE s IS NULL), (SELECT count() FROM t_flag_lc WHERE s IS NULL SETTINGS use_skip_indexes = 0);
SELECT 's LIKE v0150%', (SELECT count() FROM t_flag_lc WHERE s LIKE 'v0150%'), (SELECT count() FROM t_flag_lc WHERE s LIKE 'v0150%' SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_lc;

SELECT 'Nullable(Float64) with NaN';
DROP TABLE IF EXISTS t_flag_nan;
CREATE TABLE t_flag_nan (k UInt64, f Nullable(Float64), INDEX if_ f TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 1;
-- Granules of {NaN, NULL}, of {NaN, 1, NULL} and of numbers with NULL.
INSERT INTO t_flag_nan SELECT number, multiIf(number < 2000, if(number % 2 = 0, NULL, nan), number < 4000, multiIf(number % 3 = 0, NULL, number % 3 = 1, nan, 1), if(number % 100 = 0, NULL, number)) FROM numbers(10000);
SELECT 'f = 1', (SELECT count() FROM t_flag_nan WHERE f = 1), (SELECT count() FROM t_flag_nan WHERE f = 1 SETTINGS use_skip_indexes = 0);
SELECT 'f > 0', (SELECT count() FROM t_flag_nan WHERE f > 0), (SELECT count() FROM t_flag_nan WHERE f > 0 SETTINGS use_skip_indexes = 0);
SELECT 'f != 1', (SELECT count() FROM t_flag_nan WHERE f != 1), (SELECT count() FROM t_flag_nan WHERE f != 1 SETTINGS use_skip_indexes = 0);
SELECT 'isNaN(f)', (SELECT count() FROM t_flag_nan WHERE isNaN(f)), (SELECT count() FROM t_flag_nan WHERE isNaN(f) SETTINGS use_skip_indexes = 0);
SELECT 'f IS NULL', (SELECT count() FROM t_flag_nan WHERE f IS NULL), (SELECT count() FROM t_flag_nan WHERE f IS NULL SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_nan;

SELECT 'Index granule of several marks: all-NULL marks first or last';
DROP TABLE IF EXISTS t_flag_g3;
CREATE TABLE t_flag_g3 (k UInt64, b Nullable(UInt64), INDEX ib b TYPE minmax GRANULARITY 3)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 1;
INSERT INTO t_flag_g3 SELECT number, if(number < 15000 ? number % 3000 < 1000 : number % 3000 >= 2000, NULL, number) FROM numbers(30000);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_g3 WHERE b = 4500) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_g3 WHERE b = 19500) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT 'b = 4500', (SELECT count() FROM t_flag_g3 WHERE b = 4500), (SELECT count() FROM t_flag_g3 WHERE b = 4500 SETTINGS use_skip_indexes = 0);
SELECT 'b = 19500', (SELECT count() FROM t_flag_g3 WHERE b = 19500), (SELECT count() FROM t_flag_g3 WHERE b = 19500 SETTINGS use_skip_indexes = 0);
SELECT 'b IS NULL', (SELECT count() FROM t_flag_g3 WHERE b IS NULL), (SELECT count() FROM t_flag_g3 WHERE b IS NULL SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_g3;

SELECT 'A function of the column reads no more granules than with the setting off';
DROP TABLE IF EXISTS t_flag_neg_0;
DROP TABLE IF EXISTS t_flag_neg_1;
CREATE TABLE t_flag_neg_0 (k UInt64, a UInt64, b Nullable(Int64), INDEX ia a TYPE minmax, INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, minmax_index_store_null_flag = 0;
CREATE TABLE t_flag_neg_1 (k UInt64, a UInt64, b Nullable(Int64), INDEX ia a TYPE minmax, INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, minmax_index_store_null_flag = 1;
INSERT INTO t_flag_neg_0 SELECT number, number, if(number % 100 = 0, NULL, toInt64(number)) FROM numbers(100000);
INSERT INTO t_flag_neg_1 SELECT number, number, if(number % 100 = 0, NULL, toInt64(number)) FROM numbers(100000);
OPTIMIZE TABLE t_flag_neg_0 FINAL;
OPTIMIZE TABLE t_flag_neg_1 FINAL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_neg_0 WHERE -b = -5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_neg_1 WHERE -b = -5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT '-b = -5001', (SELECT count() FROM t_flag_neg_1 WHERE -b = -5001), (SELECT count() FROM t_flag_neg_1 WHERE -b = -5001 SETTINGS use_skip_indexes = 0);
SELECT 'intDiv(b, -2) = -2500', (SELECT count() FROM t_flag_neg_1 WHERE intDiv(b, -2) = -2500), (SELECT count() FROM t_flag_neg_1 WHERE intDiv(b, -2) = -2500 SETTINGS use_skip_indexes = 0);
SELECT 'a = 50 OR -b = -5001', (SELECT count() FROM t_flag_neg_1 WHERE a = 50 OR -b = -5001), (SELECT count() FROM t_flag_neg_1 WHERE a = 50 OR -b = -5001 SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_neg_0;
DROP TABLE t_flag_neg_1;

SELECT 'Granules without NULL, of NULL only, and with both';
DROP TABLE IF EXISTS t_flag_kinds;
CREATE TABLE t_flag_kinds (k UInt64, b Nullable(UInt64), INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 1;
INSERT INTO t_flag_kinds SELECT number, multiIf(number < 1000, number, number < 2000, NULL, if(number % 100 = 0, NULL, number)) FROM numbers(3000);
OPTIMIZE TABLE t_flag_kinds FINAL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_kinds WHERE b IS NULL) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_kinds WHERE b IS NOT NULL) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_kinds WHERE b = 500) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_kinds WHERE b = 2500) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT 'b IS NULL', (SELECT count() FROM t_flag_kinds WHERE b IS NULL), (SELECT count() FROM t_flag_kinds WHERE b IS NULL SETTINGS use_skip_indexes = 0);
SELECT 'b IS NOT NULL', (SELECT count() FROM t_flag_kinds WHERE b IS NOT NULL), (SELECT count() FROM t_flag_kinds WHERE b IS NOT NULL SETTINGS use_skip_indexes = 0);
SELECT 'b = 500', (SELECT count() FROM t_flag_kinds WHERE b = 500), (SELECT count() FROM t_flag_kinds WHERE b = 500 SETTINGS use_skip_indexes = 0);
SELECT 'b = 2500', (SELECT count() FROM t_flag_kinds WHERE b = 2500), (SELECT count() FROM t_flag_kinds WHERE b = 2500 SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_kinds;

SELECT 'DROP INDEX removes the v3 index, standalone and packed';
DROP TABLE IF EXISTS t_flag_drop_s;
DROP TABLE IF EXISTS t_flag_drop_p;
CREATE TABLE t_flag_drop_s (k UInt64, b Nullable(UInt64), INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0, minmax_index_store_null_flag = 1;
CREATE TABLE t_flag_drop_p (k UInt64, b Nullable(UInt64), INDEX ib b TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 1048576, minmax_index_store_null_flag = 1;
INSERT INTO t_flag_drop_s SELECT number, if(number % 100 = 0, NULL, number) FROM numbers(10000);
INSERT INTO t_flag_drop_p SELECT number, if(number % 100 = 0, NULL, number) FROM numbers(10000);
ALTER TABLE t_flag_drop_s DROP INDEX ib;
ALTER TABLE t_flag_drop_p DROP INDEX ib;
ALTER TABLE t_flag_drop_s UPDATE b = b + 1000000 WHERE 1;
ALTER TABLE t_flag_drop_p UPDATE b = b + 1000000 WHERE 1;
ALTER TABLE t_flag_drop_s ADD INDEX ib b TYPE minmax;
ALTER TABLE t_flag_drop_p ADD INDEX ib b TYPE minmax;
SELECT 'standalone b = 1005001', (SELECT count() FROM t_flag_drop_s WHERE b = 1005001), (SELECT count() FROM t_flag_drop_s WHERE b = 1005001 SETTINGS use_skip_indexes = 0);
SELECT 'packed b = 1005001', (SELECT count() FROM t_flag_drop_p WHERE b = 1005001), (SELECT count() FROM t_flag_drop_p WHERE b = 1005001 SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_drop_s;
DROP TABLE t_flag_drop_p;

SELECT 'A two-column index keeps format v2';
DROP TABLE IF EXISTS t_flag_two_0;
DROP TABLE IF EXISTS t_flag_two_1;
CREATE TABLE t_flag_two_0 (k UInt64, a UInt64, b Nullable(UInt64), INDEX iba (b, a) TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 0;
CREATE TABLE t_flag_two_1 (k UInt64, a UInt64, b Nullable(UInt64), INDEX iba (b, a) TYPE minmax)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', minmax_index_store_null_flag = 1;
INSERT INTO t_flag_two_0 SELECT number, number, if(number % 100 = 0, NULL, number) FROM numbers(10000);
INSERT INTO t_flag_two_1 SELECT number, number, if(number % 100 = 0, NULL, number) FROM numbers(10000);
OPTIMIZE TABLE t_flag_two_0 FINAL;
OPTIMIZE TABLE t_flag_two_1 FINAL;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_two_0 WHERE b = 5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_flag_two_1 WHERE b = 5001) WHERE explain ILIKE '%Granules:%' SETTINGS enable_parallel_replicas = 0;
SELECT 'b = 5001', (SELECT count() FROM t_flag_two_1 WHERE b = 5001), (SELECT count() FROM t_flag_two_1 WHERE b = 5001 SETTINGS use_skip_indexes = 0);
SELECT 'b IS NULL', (SELECT count() FROM t_flag_two_1 WHERE b IS NULL), (SELECT count() FROM t_flag_two_1 WHERE b IS NULL SETTINGS use_skip_indexes = 0);
SELECT 'a = 7001 AND b = 7001', (SELECT count() FROM t_flag_two_1 WHERE a = 7001 AND b = 7001), (SELECT count() FROM t_flag_two_1 WHERE a = 7001 AND b = 7001 SETTINGS use_skip_indexes = 0);
DROP TABLE t_flag_two_0;
DROP TABLE t_flag_two_1;
