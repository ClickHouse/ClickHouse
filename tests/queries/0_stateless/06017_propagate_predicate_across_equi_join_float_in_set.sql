-- A float `IN` is not copied across the join: the set compares bits, while a sort-based join takes every NaN as one key

-- Under parallel replicas the reads are remote and the pass bails
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS prop_in_float_src;
DROP TABLE IF EXISTS prop_in_float_dst;
DROP TABLE IF EXISTS prop_in_farr_src;
DROP TABLE IF EXISTS prop_in_farr_dst;

CREATE TABLE prop_in_float_src (k Float64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE prop_in_float_dst (k Float64, v String) ENGINE = MergeTree ORDER BY k;

-- The source NaN has the bits of the `nan` literal, the target NaN is 0xFFF8000000000000
INSERT INTO prop_in_float_src SELECT nan, 'src_nan' UNION ALL SELECT 1, 'src_one';
INSERT INTO prop_in_float_dst SELECT reinterpretAsFloat64(toUInt64('18444492273895866368')), 'dst_nan' UNION ALL SELECT 1, 'dst_one';

SELECT (SELECT reinterpretAsUInt64(k) FROM prop_in_float_src WHERE isNaN(k)) != (SELECT reinterpretAsUInt64(k) FROM prop_in_float_dst WHERE isNaN(k));

SELECT s.v, d.v
FROM prop_in_float_src AS s
INNER JOIN prop_in_float_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge';

SELECT s.v, d.v
FROM (SELECT * FROM prop_in_float_src WHERE k IN (nan, 1.)) AS s
INNER JOIN prop_in_float_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 1;

SELECT s.v, d.v
FROM (SELECT * FROM prop_in_float_src WHERE k IN (nan, 1.)) AS s
INNER JOIN prop_in_float_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0;

SELECT s.v, d.v
FROM (SELECT * FROM prop_in_float_src WHERE k IN (nan, 1.)) AS s
INNER JOIN prop_in_float_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'partial_merge', query_plan_propagate_predicate_across_join = 1;

SELECT s.v, d.v
FROM (SELECT * FROM prop_in_float_src WHERE k IN (nan, 1.)) AS s
LEFT JOIN prop_in_float_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 1;

CREATE TABLE prop_in_farr_src (k Array(Float64), v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE prop_in_farr_dst (k Array(Float64), v String) ENGINE = MergeTree ORDER BY k;

INSERT INTO prop_in_farr_src SELECT [nan], 'src_nan' UNION ALL SELECT [1.], 'src_one';
INSERT INTO prop_in_farr_dst SELECT [reinterpretAsFloat64(toUInt64('18444492273895866368'))], 'dst_nan' UNION ALL SELECT [1.], 'dst_one';

SELECT s.v, d.v
FROM (SELECT * FROM prop_in_farr_src WHERE k IN ([nan], [1.])) AS s
INNER JOIN prop_in_farr_dst AS d ON s.k = d.k
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 1;

-- The `IN` stays on the source only, a comparison on the same key is still copied
SELECT countIf(explain LIKE '%ilter column:%k IN (nan, 1.)%')
FROM
(
    EXPLAIN PLAN actions = 1
    SELECT s.v, d.v
    FROM (SELECT * FROM prop_in_float_src WHERE k IN (nan, 1.)) AS s
    INNER JOIN prop_in_float_dst AS d ON s.k = d.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 1
);

SELECT countIf(explain LIKE '%ilter column:%k > 0.5%')
FROM
(
    EXPLAIN PLAN actions = 1
    SELECT s.v, d.v
    FROM (SELECT * FROM prop_in_float_src WHERE k > 0.5) AS s
    INNER JOIN prop_in_float_dst AS d ON s.k = d.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 1
);

DROP TABLE prop_in_float_src;
DROP TABLE prop_in_float_dst;
DROP TABLE prop_in_farr_src;
DROP TABLE prop_in_farr_dst;
