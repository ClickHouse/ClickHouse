-- EXPLAIN WHATIF prints row_selectivity only when every selected part has statistics for the columns of the filter.

SET materialize_statistics_on_insert = 1, use_statistics_for_part_pruning = 0, use_skip_indexes = 1, enable_parallel_replicas = 0;

CREATE TABLE t (p UInt8, a UInt64, b UInt64 STATISTICS(basic, uniq), s Nullable(String), e Enum8('x' = 1)) ENGINE = MergeTree PARTITION BY p ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '',
        add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;

INSERT INTO t SELECT 0, number, number % 4, NULL, 'x' FROM numbers(100);
ALTER TABLE t ADD STATISTICS s, e TYPE basic, uniq;
INSERT INTO t SELECT 1, number, number % 4, 'x', 'x' FROM numbers(100);

CREATE HYPOTHETICAL INDEX i ON t (s, b) TYPE minmax GRANULARITY 1;

SELECT '-- the part p = 0 has no statistics for s';
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s = 'x')
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';

SELECT '-- both parts have statistics for b';
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE b = 1)
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';

SELECT '-- s and b together';
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s = 'x' AND b = 1)
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';

SELECT '-- a subcolumn of s';
CREATE HYPOTHETICAL INDEX i_null ON t (s.null) TYPE minmax GRANULARITY 1;
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s.null != 0)
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';
DROP HYPOTHETICAL INDEX i_null ON t;

SELECT '-- the statistics of e are from before an ALTER of its type';
ALTER TABLE t MODIFY COLUMN e Enum8('x' = 1, 'y' = 2);
CREATE HYPOTHETICAL INDEX i_e ON t (e) TYPE minmax GRANULARITY 1;
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE e = 'x')
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';
DROP HYPOTHETICAL INDEX i_e ON t;

ALTER TABLE t MATERIALIZE STATISTICS s SETTINGS mutations_sync = 2;

SELECT '-- s again, after both parts have statistics for it';
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s = 'x')
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';

SELECT '-- s and b together, the same';
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s = 'x' AND b = 1)
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';

SELECT '-- a subcolumn of s, the same';
CREATE HYPOTHETICAL INDEX i_null ON t (s.null) TYPE minmax GRANULARITY 1;
SELECT trimLeft(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE s.null != 0)
WHERE explain ILIKE '%source:%' OR explain ILIKE '%row_selectivity:%';
DROP HYPOTHETICAL INDEX i_null ON t;

DROP TABLE t;
