-- Random settings limits: query_plan_merge_filter_into_join_condition=(1, None)
-- With `use_variant_default_implementation_for_comparisons = 1`, `equals` matches `Variant` values held by different
-- alternatives (`Bool` true and `Int32` 1), which a JOIN key does not, so such a `WHERE` equality stays a filter.

SET enable_parallel_replicas = 0;
SET query_plan_join_swap_table = 'false';
SET enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_limit = 10;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS u;
DROP TABLE IF EXISTS d;

CREATE TABLE t (id UInt8, x Variant(Bool, Int32)) ENGINE = Memory;
INSERT INTO t SELECT 1, true;
INSERT INTO t SELECT 2, toInt32(1);

CREATE TABLE u (id UInt8, v Variant(UInt64, String)) ENGINE = Memory;
INSERT INTO u VALUES (1, 1::UInt64), (2, 'a');

CREATE TABLE d (id UInt8, x Dynamic) ENGINE = Memory;
INSERT INTO d SELECT 1, true;
INSERT INTO d SELECT 2, toInt32(1);

SELECT '-- Query A';
SELECT a.id, b.id, a.x = b.x AS eq FROM t AS a CROSS JOIN t AS b ORDER BY 1, 2;

SELECT '-- Query B';
SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x ORDER BY 1, 2;

SELECT '-- Query C';
SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE CASE WHEN a.x = b.x THEN 1 ELSE 0 END ORDER BY 1, 2;

SELECT '-- Each rewrite alone, and the comma join';
SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x ORDER BY 1, 2
SETTINGS cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 0;
SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x ORDER BY 1, 2
SETTINGS cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 1;
SELECT a.id, b.id FROM t AS a, t AS b WHERE a.x = b.x ORDER BY 1, 2;

SELECT '-- Tuple';
SELECT a.id, b.id FROM t AS a, t AS b WHERE tuple(a.x) = tuple(b.x) ORDER BY 1, 2;
SELECT a.id, b.id FROM t AS a, t AS b WHERE identity(tuple(a.x)) = identity(tuple(b.x)) ORDER BY 1, 2;
SELECT a.id, b.id FROM t AS a, t AS b WHERE identity(tuple(a.x)) = identity(tuple(b.x)) ORDER BY 1, 2 SETTINGS cross_to_inner_join_rewrite = 0;

SELECT '-- A subquery with its own setting';
SELECT * FROM (SELECT a.id, b.id FROM t AS a, t AS b WHERE a.x = b.x SETTINGS use_variant_default_implementation_for_comparisons = 1) ORDER BY ALL
SETTINGS use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 1;

SELECT '-- With use_variant_default_implementation_for_comparisons = 0 the comparison is native and the rewrite stays';
SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x ORDER BY 1, 2 SETTINGS use_variant_default_implementation_for_comparisons = 0;
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x
    SETTINGS use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 1
);
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x
    SETTINGS use_variant_default_implementation_for_comparisons = 1, cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 1
);
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x
    SETTINGS use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 1
);
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT a.id, b.id FROM t AS a CROSS JOIN t AS b WHERE a.x = b.x
    SETTINGS use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 0
);

SELECT '-- Dynamic = Variant with allow_dynamic_type_in_join_keys = 1: the rewrite follows the Variant setting';
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT d.id, t.id FROM d, t WHERE d.x = t.x
    SETTINGS allow_dynamic_type_in_join_keys = 1, use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 1
);
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT d.id, t.id FROM d, t WHERE d.x = t.x
    SETTINGS allow_dynamic_type_in_join_keys = 1, use_variant_default_implementation_for_comparisons = 0, cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 0
);
SELECT countIf(explain ILIKE '%Type: inner%'), countIf(explain ILIKE '%Type: cross%')
FROM (
    EXPLAIN SELECT d.id, t.id FROM d, t WHERE d.x = t.x
    SETTINGS allow_dynamic_type_in_join_keys = 1, use_variant_default_implementation_for_comparisons = 1, cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 1
);

SELECT '-- Alternatives that equals cannot compare';
SELECT a.id, b.id FROM u AS a, u AS b WHERE a.v = b.v ORDER BY 1, 2; -- { serverError NO_COMMON_TYPE }
SELECT a.id, b.id FROM u AS a, u AS b WHERE CASE WHEN a.v = b.v THEN 1 ELSE 0 END ORDER BY 1, 2; -- { serverError NO_COMMON_TYPE }
SELECT a.id, b.id FROM u AS a, u AS b WHERE a.v = b.v ORDER BY 1, 2 SETTINGS variant_throw_on_type_mismatch = 0;
SELECT a.id, b.id FROM u AS a, u AS b WHERE CASE WHEN a.v = b.v THEN 1 ELSE 0 END ORDER BY 1, 2 SETTINGS variant_throw_on_type_mismatch = 0;

SELECT '-- cross_to_inner_join_rewrite = 2 finds no equi-join condition';
SELECT a.id, b.id FROM t AS a, t AS b WHERE a.x = b.x ORDER BY 1, 2 SETTINGS cross_to_inner_join_rewrite = 2; -- { serverError INCORRECT_QUERY }

DROP TABLE t;
DROP TABLE u;
DROP TABLE d;
