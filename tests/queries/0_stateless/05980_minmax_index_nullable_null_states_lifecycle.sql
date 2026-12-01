-- Parts of a `minmax` index on a `Nullable` column in format version 2 and 3 (`minmax_index_store_null_flag`): mixed
-- parts in one query, a rebuild by `ALTER UPDATE`, `DROP` / `ADD INDEX` with a standalone and a packed index file, and
-- the setting turned off again. Granules of 100 rows with two NULLs each. Every query returns one matching row.

SET use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, use_skip_indexes = 1, mutations_sync = 2, force_primary_key_reverse_order = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS t_standalone;
DROP TABLE IF EXISTS t_packed;

CREATE TABLE t_standalone (k UInt64, b Nullable(Int64), INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0, minmax_index_store_null_flag = 0;

CREATE TABLE t_packed (k UInt64, b Nullable(Int64), INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 1048576, minmax_index_store_null_flag = 1;

SELECT '-- mixed parts: rows 0-4999 written as v2, rows 5000-9999 as v3. b = 4001 keeps 41 granules of the v2 part';
SELECT '-- (every one whose min is at most 4001), b = 9001 keeps all 50 of the v2 part and 1 of the v3 part';
INSERT INTO t_standalone SELECT number, if(number % 50 = 7, NULL, number) FROM numbers(5000);
ALTER TABLE t_standalone MODIFY SETTING minmax_index_store_null_flag = 1;
INSERT INTO t_standalone SELECT number, if(number % 50 = 7, NULL, number) FROM numbers(5000, 5000);
SELECT count(), sum(k) FROM t_standalone WHERE b = 4001;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 4001) WHERE explain LIKE '%Granules:%';
SELECT count(), sum(k) FROM t_standalone WHERE b = 9001;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 9001) WHERE explain LIKE '%Granules:%';

INSERT INTO t_packed SELECT number, if(number % 50 = 7, NULL, number) FROM numbers(10000);

SELECT '-- ALTER UPDATE rebuilds the index of both parts as v3, the old .idx2 is not carried over: b = 104001 is found in 1 granule';
ALTER TABLE t_standalone UPDATE b = b + 100000 WHERE b IS NOT NULL;
ALTER TABLE t_packed UPDATE b = b + 100000 WHERE b IS NOT NULL;
SELECT count(), sum(k) FROM t_standalone WHERE b = 104001;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 104001) WHERE explain LIKE '%Granules:%';
SELECT count(), sum(k) FROM t_packed WHERE b = 104001;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_packed WHERE b = 104001) WHERE explain LIKE '%Granules:%';

SELECT '-- the merge writes v3: 1 granule';
OPTIMIZE TABLE t_standalone FINAL;
SELECT count(), sum(k) FROM t_standalone WHERE b = 104001;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 104001) WHERE explain LIKE '%Granules:%';

SELECT '-- DROP INDEX, UPDATE, ADD INDEX: no index data is left, so the index keeps every granule until MATERIALIZE INDEX';
ALTER TABLE t_standalone DROP INDEX ib;
ALTER TABLE t_packed DROP INDEX ib;
ALTER TABLE t_standalone UPDATE b = b + 1 WHERE b IS NOT NULL;
ALTER TABLE t_packed UPDATE b = b + 1 WHERE b IS NOT NULL;
ALTER TABLE t_standalone ADD INDEX ib b TYPE minmax GRANULARITY 1;
ALTER TABLE t_packed ADD INDEX ib b TYPE minmax GRANULARITY 1;
SELECT table, sum(secondary_indices_compressed_bytes) > 0 FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_standalone', 't_packed') AND active GROUP BY table ORDER BY table;
SELECT count(), sum(k) FROM t_standalone WHERE b = 104002;
SELECT count(), sum(k) FROM t_packed WHERE b = 104002;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_packed WHERE b = 104002) WHERE explain LIKE '%Granules:%';
ALTER TABLE t_standalone MATERIALIZE INDEX ib;
ALTER TABLE t_packed MATERIALIZE INDEX ib;
SELECT count(), sum(k) FROM t_standalone WHERE b = 104002;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 104002) WHERE explain LIKE '%Granules:%';
SELECT count(), sum(k) FROM t_packed WHERE b = 104002;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_packed WHERE b = 104002) WHERE explain LIKE '%Granules:%';

SELECT '-- the setting turned off again: the merge writes v2, which keeps the 51 granules whose min is at most 105002';
ALTER TABLE t_standalone MODIFY SETTING minmax_index_store_null_flag = 0;
OPTIMIZE TABLE t_standalone FINAL;
SELECT count(), sum(k) FROM t_standalone WHERE b = 105002;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT k FROM t_standalone WHERE b = 105002) WHERE explain LIKE '%Granules:%';

SELECT '-- CLEAR INDEX removes the index data';
ALTER TABLE t_packed CLEAR INDEX ib;
SELECT table, sum(secondary_indices_compressed_bytes) > 0 FROM system.parts
WHERE database = currentDatabase() AND table = 't_packed' AND active GROUP BY table;
SELECT count(), sum(k) FROM t_packed WHERE b = 104002;

DROP TABLE t_standalone;
DROP TABLE t_packed;
