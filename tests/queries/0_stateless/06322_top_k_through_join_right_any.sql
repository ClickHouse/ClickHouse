-- the old right any join drops right rows, so a top-k must not go below its right side

SET query_plan_top_k_through_join = 1, any_join_distinct_right_table_keys = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = false, query_plan_max_limit_for_top_k_optimization = 0;
-- one hash table filled in insertion order, so any keeps the first right row of a key
SET join_algorithm = 'hash', max_threads = 1;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k UInt64, v String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (k UInt64, s Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l VALUES (1, 'x');
INSERT INTO r VALUES (1, 10), (1, 5), (2, 30);

SELECT r.s, l.v FROM l RIGHT ANY JOIN r ON l.k = r.k ORDER BY r.s;
SELECT r.s, l.v FROM l RIGHT ANY JOIN r ON l.k = r.k ORDER BY r.s LIMIT 1;

DROP TABLE l;
DROP TABLE r;
