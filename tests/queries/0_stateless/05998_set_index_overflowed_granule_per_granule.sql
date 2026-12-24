-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN indexes = 1 gains a per-node Granules block.

-- A set(N) granule with more than N distinct values stores none and is always kept. When the index is evaluated
-- granule by granule (secondary_indices_enable_bulk_filtering = 0, or an OR over several skip indexes), the granules
-- after it must still be pruned, and must not reuse the values of the granule before it.
-- 100 granules of 8 rows: granule g holds a = g and b = g, except granules 0 and 60, which hold 8 distinct values of a;
-- granule 60 also holds a = 30.

SET explain_query_plan_default = 'legacy';
SET use_query_condition_cache = 0, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS t_set_overflow;
CREATE TABLE t_set_overflow (k UInt64, a UInt32, b UInt32, INDEX ia a TYPE set(4) GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_set_overflow SELECT number, multiIf(number < 8, 1000 + number, intDiv(number, 8) = 60, if(number % 8 = 0, 30, 2000 + number % 8), intDiv(number, 8)), intDiv(number, 8) FROM numbers(800);
OPTIMIZE TABLE t_set_overflow FINAL;

-- Granules 0, 10, 20, 30 and 60, in both modes.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_overflow WHERE a IN (10, 20, 30) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_overflow WHERE a IN (10, 20, 30) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_overflow WHERE a IN (10, 20, 30) SETTINGS secondary_indices_enable_bulk_filtering = 0;
SELECT count() FROM t_set_overflow WHERE a IN (10, 20, 30) SETTINGS secondary_indices_enable_bulk_filtering = 1;

-- An OR over both indexes is evaluated granule by granule: granules 0, 10, 20, 50 and 60.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_overflow WHERE a IN (10, 20) OR b = 50 SETTINGS use_skip_indexes_for_disjunctions = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_overflow WHERE a IN (10, 20) OR b = 50 SETTINGS use_skip_indexes_for_disjunctions = 1;

DROP TABLE t_set_overflow;
