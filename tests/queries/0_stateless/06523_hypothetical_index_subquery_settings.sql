-- a hypothetical index follows the settings of the subquery that reads the table, as a real index does

SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_hypo;
DROP TABLE IF EXISTS t_real;
CREATE TABLE t_hypo (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
CREATE TABLE t_real (a UInt64, b UInt64, INDEX idx_b b TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_hypo SELECT number, number FROM numbers(10000);
INSERT INTO t_real SELECT number, number FROM numbers(10000);
CREATE HYPOTHETICAL INDEX idx_b ON t_hypo (b) TYPE minmax GRANULARITY 1;

SELECT 'inner use_skip_indexes = 0';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT a FROM t_real WHERE b = 42 SETTINGS use_skip_indexes = 0)) WHERE explain LIKE '%Name: idx_b%';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT a FROM t_hypo WHERE b = 42 SETTINGS use_skip_indexes = 0)) WHERE explain LIKE '  status:%';

SELECT 'outer use_skip_indexes = 0, inner use_skip_indexes = 1';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT a FROM t_real WHERE b = 42 SETTINGS use_skip_indexes = 1) SETTINGS use_skip_indexes = 0) WHERE explain LIKE '%Name: idx_b%';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT a FROM t_hypo WHERE b = 42 SETTINGS use_skip_indexes = 1) SETTINGS use_skip_indexes = 0) WHERE explain LIKE '  status:%';

SELECT 'inner ignore_data_skipping_indices';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT * FROM (SELECT a FROM t_real WHERE b = 42 SETTINGS ignore_data_skipping_indices = 'idx_b')) WHERE explain LIKE '%Name: idx_b%';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT a FROM t_hypo WHERE b = 42 SETTINGS ignore_data_skipping_indices = 'idx_b')) WHERE explain LIKE '  status:%';

DROP TABLE t_hypo;
DROP TABLE t_real;
