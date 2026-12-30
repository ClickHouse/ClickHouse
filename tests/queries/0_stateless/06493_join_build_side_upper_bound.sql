-- The row estimate of a `HAVING`, `INTERSECT` or `EXCEPT` subquery is an upper bound: the number of groups, or the rows of
-- the first input. `query_plan_join_swap_table = 'auto'` can use it to build the hash table from the subquery, but a large
-- upper bound does not prove that the subquery is large, so it must not move the subquery to the probe side.
-- Each line shows the outer join as `probe side ⋈ build side`.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
SET explain_query_plan_default = 'pretty';
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET collect_hash_table_stats_during_joins = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS big;
DROP TABLE IF EXISTS other;
DROP TABLE IF EXISTS tiny;
DROP TABLE IF EXISTS minus10;
DROP TABLE IF EXISTS offsets;

CREATE TABLE big (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE other (item UInt64, category UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE tiny (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE minus10 (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE offsets (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO big SELECT number FROM numbers(100000);
INSERT INTO other SELECT number, number % 100 FROM numbers(80000);
INSERT INTO tiny SELECT number FROM numbers(10);
INSERT INTO minus10 SELECT number FROM numbers(10, 99990);
INSERT INTO offsets SELECT if(number < 10, number, number + 100000) FROM numbers(100000);

-- The upper bound is 100 thousand rows, the subquery has 10, `other` has 80 thousand: the subquery stays on the build side.
SELECT 'HAVING', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) < 10) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) < 10) AS i WHERE o.item = i.item;

SELECT 'EXCEPT ALL', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i WHERE o.item = i.item;

SELECT 'INTERSECT ALL', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big INTERSECT ALL SELECT item FROM offsets) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT item FROM big INTERSECT ALL SELECT item FROM offsets) AS i WHERE o.item = i.item;

-- The estimate of a union or an aggregation above such a subquery still rests on the upper bound.
SELECT 'UNION ALL and GROUP BY above EXCEPT ALL', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) UNION ALL SELECT item FROM tiny) GROUP BY item) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- The same against a join of two tables.
SELECT 'three tables', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- In the following cases the larger estimate is not an upper bound, so the hash table is built from `other`.
SELECT 'UNION ALL', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big UNION ALL SELECT item FROM tiny) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT 'LIMIT', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) LIMIT 90000) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- The number of rows that an earlier run measured.
SET collect_hash_table_stats_during_joins = 1;
SET use_hash_table_stats_for_join_reordering = 1;
SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) >= 0) AS i WHERE o.item = i.item;
SELECT 'measured', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) >= 0) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

DROP TABLE big;
DROP TABLE other;
DROP TABLE tiny;
DROP TABLE minus10;
DROP TABLE offsets;
