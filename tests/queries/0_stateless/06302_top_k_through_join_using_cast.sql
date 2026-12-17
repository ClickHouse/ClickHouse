-- using casts the enum key to string in the join, so the key sorts differently above it
SET max_threads = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_read_in_order_through_join = 0;
SET query_plan_top_k_through_join = 1, query_plan_max_limit_for_top_k_optimization = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
CREATE TABLE l (k Enum8('b' = 1, 'a' = 2)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (k String, x UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l VALUES ('b'), ('a');
INSERT INTO r VALUES ('b', 5), ('a', 1);

SELECT k FROM l LEFT JOIN r USING (k) ORDER BY k LIMIT 1;
SELECT k FROM r RIGHT JOIN l USING (k) ORDER BY k LIMIT 1;
SELECT l.k, r.x FROM (SELECT k FROM l GROUP BY k) AS l LEFT JOIN r USING (k) ORDER BY l.k, r.x LIMIT 1;
SELECT l.k, r.x FROM (SELECT k FROM l GROUP BY k) AS l LEFT JOIN r USING (k) ORDER BY l.k LIMIT 1 WITH TIES;

DROP TABLE l;
DROP TABLE r;
