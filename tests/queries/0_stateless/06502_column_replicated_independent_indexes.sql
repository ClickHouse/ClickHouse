SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0;
SET query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0;
SET max_threads = 1, enable_adaptive_aggregator = 0;

-- The first position holds '2' in `a` and '1' in `b`. Two positions in `a` hold the same string.
DROP VIEW IF EXISTS replicated_pairs;
CREATE VIEW replicated_pairs AS
SELECT id, a, b, r
FROM values('id UInt8, a String', (0, '2'), (1, '1'), (2, '2'))
ARRAY JOIN ['1', '2'] AS b
ARRAY JOIN range(3) AS r;

-- Compare values across independent indexes and against a plain string on either side.
SELECT countIf(a = b), countIf(a < b), countIf(a >= toString(r)), countIf(toString(r) < b)
FROM replicated_pairs;

-- Equal pairs share a group even if their positions differ. A lone `count` updates its counter in place.
SELECT a, b, sum(r + 1) FROM replicated_pairs GROUP BY a, b ORDER BY a, b;
SELECT a, b, count() FROM replicated_pairs GROUP BY a, b ORDER BY a, b;

-- Each position in `b` must contribute to both groups of `r % 2`.
SELECT a, r % 2 AS g, min(b), max(b) FROM replicated_pairs GROUP BY a, g ORDER BY a, g;
SELECT b, toString(r) AS s, count() FROM replicated_pairs GROUP BY b, s ORDER BY b, s;

-- The filter removes every reference to '1' from `a`. The radix router must skip that position.
SELECT uniqExact(a) FROM replicated_pairs WHERE id != 1 SETTINGS optimize_uniq_exact_radix_partitioning = 1;

DROP VIEW replicated_pairs;
