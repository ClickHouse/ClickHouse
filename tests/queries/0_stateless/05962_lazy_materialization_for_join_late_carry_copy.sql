-- Lazy materialization over joins: a value that crosses the LIMIT is copied as high as the plan has it as a column, so
-- that a value something below the LIMIT needs as well, such as a join key, goes into a join once, under its own name,
-- as in the plan without lazy materialization. Each query is compared with lazy materialization over joins off. The
-- plans show that the copies (`__lazy_carried_N`) appear only above the join, and the inputs of the join are the same as
-- without lazy materialization. Lines that random settings can change are not shown.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_lazy_materialization_for_join = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
-- Pinned so that both sides of a join are read directly, and the join keeps the order it is written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
-- Pinned so that the plans do not get a top-K filter in PREWHERE.
SET use_top_k_dynamic_filtering = 0;
-- Pinned so that the sorting and the LIMIT go below a LEFT JOIN when they sort by the left side only.
SET query_plan_max_limit_for_top_k_optimization = 0, query_plan_top_k_through_join = 1;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k String, a UInt64, s String, heavy String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
CREATE TABLE r (k String, id String, st String, payload String) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64;
INSERT INTO l SELECT toString(number), number, toString(number % 7), repeat('x', 50) FROM numbers(2000);
INSERT INTO r SELECT toString(number % 2000), toString(number % 3000), if(number % 3 = 0, 'Open', 'Closed'), repeat('p', 50) FROM numbers(10000);

SELECT '-- a value of a side that is not read lazily is a join key and in the result';
SELECT l.heavy = repeat('x', 50), g.kk, g.c FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3;
SELECT l.heavy = repeat('x', 50), g.kk, g.c FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT explain FROM (EXPLAIN header = 1, description = 0
    SELECT l.heavy = repeat('x', 50), g.kk, g.c FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
    ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3)
WHERE NOT match(explain, 'Cost:|Selectivity:|Output rows:|rows estimated|Type:|Read type:|Parts:|Skip merging:');

SELECT '-- the probe side is not read lazily at the join: the LIMIT is also below the LEFT JOIN';
SELECT l.k, concat(r.k, 'r') AS x, l.heavy = repeat('x', 50) FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.s, l.a LIMIT 3;
SELECT l.k, concat(r.k, 'r') AS x, l.heavy = repeat('x', 50) FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.s, l.a LIMIT 3
SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT explain FROM (EXPLAIN header = 1, description = 0
    SELECT l.k, concat(r.k, 'r') AS x, l.heavy = repeat('x', 50) FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.s, l.a LIMIT 3)
WHERE NOT match(explain, 'Cost:|Selectivity:|Output rows:|rows estimated|Type:|Read type:|Parts:|Skip merging:');

SELECT '-- a step above the join drops the value: computed again above the LIMIT from it';
SELECT l.heavy = repeat('x', 50), upper(g.kk) AS u FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3;
SELECT l.heavy = repeat('x', 50), upper(g.kk) AS u FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT explain FROM (EXPLAIN header = 1, description = 0
    SELECT l.heavy = repeat('x', 50), upper(g.kk) AS u FROM l JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r GROUP BY kk) AS g
    ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 3)
WHERE NOT match(explain, 'Cost:|Selectivity:|Output rows:|rows estimated|Type:|Read type:|Parts:|Skip merging:');

SELECT '-- the padded side of a LEFT JOIN with join_use_nulls';
SELECT l.k, l.heavy = repeat('x', 50), g.kk, g.c FROM l LEFT JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r WHERE id < '5' GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 5 SETTINGS join_use_nulls = 1;
SELECT l.k, l.heavy = repeat('x', 50), g.kk, g.c FROM l LEFT JOIN (SELECT concat(id, 'w') AS kk, count() AS c FROM r WHERE id < '5' GROUP BY kk) AS g
ON g.kk = concat(l.k, 'w') ORDER BY l.s, l.a LIMIT 5 SETTINGS join_use_nulls = 1, query_plan_lazy_materialization_for_join = 0;

DROP TABLE l;
DROP TABLE r;
