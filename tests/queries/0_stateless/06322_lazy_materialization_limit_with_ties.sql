-- lazy materialization works below a limit with ties too

SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 100;
SET optimize_read_in_order = 0, enable_parallel_replicas = 0, query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0, query_plan_top_k_through_join = 0, explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (heavy String, k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (rheavy String, k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l SELECT concat('l', toString(number)), number % 20 FROM numbers(200);
INSERT INTO r SELECT concat('r', toString(number)), number FROM numbers(20);

-- the limit keeps the ten rows of each of the first two keys
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT k, heavy FROM l ORDER BY k LIMIT 15 WITH TIES);
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, heavy FROM l ORDER BY k LIMIT 15 WITH TIES);
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, heavy FROM l ORDER BY k LIMIT 15 WITH TIES)
SETTINGS query_plan_optimize_lazy_materialization = 0;

SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN
    SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.k LIMIT 15 WITH TIES);
SELECT count(), sum(cityHash64(*)) FROM (SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.k LIMIT 15 WITH TIES);
SELECT count(), sum(cityHash64(*)) FROM (SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN r ON r.k = l.k ORDER BY l.k LIMIT 15 WITH TIES)
SETTINGS query_plan_optimize_lazy_materialization = 0;

DROP TABLE l;
DROP TABLE r;
