-- The runtime filter on the tuple of the keys of a JOIN with an `Array(LowCardinality(UInt64))` key: each key has
-- only seven values, but their 49 combinations overflow the exact set, so the tuple keys are hashed into a Bloom filter.

SET allow_suspicious_low_cardinality_types = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash', join_runtime_bloom_filter_built_by_join = 'off';
SET join_runtime_filter_exact_values_limit = 10;

CREATE TABLE p (a Array(LowCardinality(UInt64)), b UInt64) ENGINE = Memory;
CREATE TABLE r (a Array(LowCardinality(UInt64)), b UInt64) ENGINE = Memory;
INSERT INTO p SELECT [number % 7], intDiv(number, 7) % 7 FROM numbers(49);
INSERT INTO r SELECT * FROM p;

SELECT count() FROM p INNER JOIN r ON p.a = r.a AND p.b = r.b SETTINGS join_runtime_filter_on_composite_key = 0;
SELECT count() FROM p INNER JOIN r ON p.a = r.a AND p.b = r.b SETTINGS join_runtime_filter_on_composite_key = 1;

DROP TABLE p;
DROP TABLE r;
