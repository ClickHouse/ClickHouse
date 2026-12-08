-- A filter reading where `Dynamic` or `JSON` keeps a value must not be pushed into the branches of
-- `INTERSECT ALL` / `EXCEPT ALL`: the set operation matches equal values stored differently in its branches.

SET enable_analyzer = 1;
SET rewrite_intersect_except_distinct_to_join = 0;
SET rewrite_intersect_except_all_to_join = 0;

DROP TABLE IF EXISTS t_dyn_l;
DROP TABLE IF EXISTS t_dyn_r;
CREATE TABLE t_dyn_l (d Dynamic(max_types = 1)) ENGINE = Memory;
CREATE TABLE t_dyn_r (d Dynamic(max_types = 1)) ENGINE = Memory;
INSERT INTO t_dyn_l VALUES ('hello');
INSERT INTO t_dyn_r VALUES (42), ('hello');

SELECT 'dynamic except', d FROM (SELECT d FROM t_dyn_l EXCEPT ALL SELECT d FROM t_dyn_r)
WHERE NOT isDynamicElementInSharedData(d) SETTINGS query_plan_filter_push_down = 1;
SELECT 'dynamic intersect', d FROM (SELECT d FROM t_dyn_l INTERSECT ALL SELECT d FROM t_dyn_r)
WHERE NOT isDynamicElementInSharedData(d) SETTINGS query_plan_filter_push_down = 1;

DROP TABLE t_dyn_l;
DROP TABLE t_dyn_r;

DROP TABLE IF EXISTS t_json_l;
DROP TABLE IF EXISTS t_json_r;
CREATE TABLE t_json_l (j JSON(max_dynamic_paths = 1)) ENGINE = Memory;
CREATE TABLE t_json_r (j JSON(max_dynamic_paths = 1)) ENGINE = Memory;
INSERT INTO t_json_l VALUES ('{"s" : 1}');
INSERT INTO t_json_r VALUES ('{"x" : 1}'), ('{"s" : 1}');

SELECT 'json except', j FROM (SELECT j FROM t_json_l EXCEPT ALL SELECT j FROM t_json_r)
WHERE has(JSONDynamicPaths(j), 's') SETTINGS query_plan_filter_push_down = 1;
SELECT 'json intersect', j FROM (SELECT j FROM t_json_l INTERSECT ALL SELECT j FROM t_json_r)
WHERE has(JSONDynamicPaths(j), 's') SETTINGS query_plan_filter_push_down = 1;

DROP TABLE t_json_l;
DROP TABLE t_json_r;
