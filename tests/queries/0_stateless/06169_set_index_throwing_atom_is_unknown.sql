-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN indexes = 1 gains a per-node Granules block.

-- https://github.com/ClickHouse/ClickHouse/issues/140923
-- A `set` index reads a condition that fails on its stored values (`gcd(0, 0)`, `toUInt32('')`) as unknown and still
-- prunes by the other conditions. 10 granules of 8 rows: granule g holds a = g % 5, b = a except NULL where a = 4,
-- and s = toString(a) except '' where a = 0.

SET explain_query_plan_default = 'legacy';
SET use_query_condition_cache = 0, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_skip_indexes_for_disjunctions = 0;

DROP TABLE IF EXISTS t_set_throwing_atom;
CREATE TABLE t_set_throwing_atom
(
    k UInt64, a Int8, b Nullable(Int8), s LowCardinality(String),
    INDEX ia a TYPE set(0) GRANULARITY 1, INDEX ib b TYPE set(0) GRANULARITY 1, INDEX is s TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_set_throwing_atom SELECT number, intDiv(number, 8) % 5, if(intDiv(number, 8) % 5 = 4, NULL, intDiv(number, 8) % 5), if(intDiv(number, 8) % 5 = 0, '', toString(intDiv(number, 8) % 5)) FROM numbers(80);
OPTIMIZE TABLE t_set_throwing_atom FINAL;

-- Each filter: bulk, granule by granule, count. `-(a * a)` alone drops the 2 granules where a = 0.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND gcd(a, a) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND gcd(a, a) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND gcd(a, a);

-- The failing condition under OR.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND (gcd(a, a) = 3 OR a = 1) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND (gcd(a, a) = 3 OR a = 1) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND (gcd(a, a) = 3 OR a = 1);

-- The failing condition under NOT: in WHERE the NOT is pushed down onto the comparisons, inside `indexHint` it reaches the index as written.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND NOT (a = 1 OR gcd(a, a) = 3) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND NOT (a = 1 OR gcd(a, a) = 3) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND NOT (a = 1 OR gcd(a, a) = 3);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND indexHint(NOT (a = 1 OR gcd(a, a) = 3)) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(a * a) AND indexHint(NOT (a = 1 OR gcd(a, a) = 3)) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(b * b) AND gcd(b, b) SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE -(b * b) AND gcd(b, b) SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_throwing_atom WHERE -(b * b) AND gcd(b, b);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE s != '' AND toUInt32(s) = 2 SETTINGS secondary_indices_enable_bulk_filtering = 1) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_set_throwing_atom WHERE s != '' AND toUInt32(s) = 2 SETTINGS secondary_indices_enable_bulk_filtering = 0) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT count() FROM t_set_throwing_atom WHERE s != '' AND toUInt32(s) = 2;

DROP TABLE t_set_throwing_atom;
