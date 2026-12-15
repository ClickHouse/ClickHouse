-- Tags: no-parallel-replicas
-- no-parallel-replicas: use_skip_indexes_on_data_read is not supported with parallel replicas
-- Random settings limits: merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=(0, 0)
-- `PartsSplitter` fault injection reads the granule on each layer border twice, which changes `read_rows`.

-- With `use_skip_indexes_for_disjunctions`, a skip index with GRANULARITY above 1 excludes every mark
-- of an index granule where its condition cannot be true, not only the first one.

SET use_skip_indexes = 1;
SET use_skip_indexes_for_disjunctions = 1;
SET use_query_condition_cache = 0;
-- A `max_rows_to_read` limit turns off skip index analysis at read time.
SET max_rows_to_read = 0;

-- 64000 rows = 1000 marks of 64 rows; x = 1 in mark 500, y = 1 in mark 0.
CREATE TABLE t_g1 (id UInt64, x UInt8, y UInt8, INDEX ix x TYPE minmax GRANULARITY 1, INDEX iy y TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

CREATE TABLE t_g4 (id UInt64, x UInt8, y UInt8, INDEX ix x TYPE minmax GRANULARITY 4, INDEX iy y TYPE minmax GRANULARITY 4)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

-- Two indexes on the same column with different granularities, the finer one declared first.
CREATE TABLE t_mixed (id UInt64, x UInt8, y UInt8,
    INDEX ix1 x TYPE minmax GRANULARITY 1, INDEX ix4 x TYPE minmax GRANULARITY 4, INDEX iy y TYPE minmax GRANULARITY 4)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_g1 SELECT number, number = 32000, number = 7 FROM numbers(64000) SETTINGS max_insert_threads = 1, max_block_size = 65536;
INSERT INTO t_g4 SELECT number, number = 32000, number = 7 FROM numbers(64000) SETTINGS max_insert_threads = 1, max_block_size = 65536;
INSERT INTO t_mixed SELECT number, number = 32000, number = 7 FROM numbers(64000) SETTINGS max_insert_threads = 1, max_block_size = 65536;

SELECT 'Index analysis at planning time';
SET use_skip_indexes_on_data_read = 0;

SELECT 't_g1', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g1 WHERE x = 1 OR y = 1);
SELECT 't_g4', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE x = 1 OR y = 1);
SELECT 't_g4 x', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE x = 1);
SELECT 't_g4 y', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE y = 1);
SELECT 't_g4 or = x + y',
    (SELECT marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE x = 1 OR y = 1))
    = (SELECT marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE x = 1))
    + (SELECT marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE y = 1));
SELECT 't_mixed', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_mixed WHERE x = 1 OR y = 1);
-- The primary key range starts at mark 501, inside the index granule that contains x = 1.
SELECT 't_g4 pk', marks FROM (EXPLAIN ESTIMATE SELECT max(x) FROM t_g4 WHERE id >= 32065);
SELECT 't_g4 pk and or', marks FROM (EXPLAIN ESTIMATE SELECT count() FROM t_g4 WHERE id >= 32065 AND (x = 1 OR y = 1));

SELECT count() FROM t_g4 WHERE x = 1 OR y = 1;
SELECT count() FROM t_mixed WHERE x = 1 OR y = 1;
SELECT count() FROM t_g4 WHERE id >= 32065 AND (x = 1 OR y = 1);

SELECT 'Index analysis at read time';
SET use_skip_indexes_on_data_read = 1;

SELECT count() FROM t_g4 WHERE x = 1 OR y = 1 SETTINGS log_comment = '06191_t_g4';
SELECT count() FROM t_mixed WHERE x = 1 OR y = 1 SETTINGS log_comment = '06191_t_mixed';
SELECT count() FROM t_g4 WHERE id >= 32065 AND (x = 1 OR y = 1);

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06191_t_g4', '06191_t_mixed')
ORDER BY log_comment;

SELECT 'Full scan';
SELECT count() FROM t_g4 WHERE x = 1 OR y = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_mixed WHERE x = 1 OR y = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_g4 WHERE id >= 32065 AND (x = 1 OR y = 1) SETTINGS use_skip_indexes = 0;

DROP TABLE t_g1;
DROP TABLE t_g4;
DROP TABLE t_mixed;
