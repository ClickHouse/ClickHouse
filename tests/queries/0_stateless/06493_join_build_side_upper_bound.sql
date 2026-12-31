-- Nothing tells how many rows a `HAVING`, `INTERSECT ALL` or `EXCEPT ALL` subquery keeps, so the join planner estimates it at
-- the middle between the fewest and the most possible rows. The maximum alone would build the hash table from the other side
-- also if the subquery has 10 rows, and to ignore it would build the hash table from a subquery that is far larger.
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
DROP TABLE IF EXISTS shrunk;

CREATE TABLE big (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE other (item UInt64, category UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE tiny (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE minus10 (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE offsets (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE shrunk (item UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO big SELECT number FROM numbers(100000);
INSERT INTO other SELECT number, number % 100 FROM numbers(80000);
INSERT INTO tiny SELECT number FROM numbers(10);
INSERT INTO minus10 SELECT number FROM numbers(10, 99990);
INSERT INTO offsets SELECT if(number < 10, number, number + 100000) FROM numbers(100000);
INSERT INTO shrunk SELECT number FROM numbers(100000);

-- The subquery has between 0 and 100 thousand rows, in fact 10, and `other` has 80 thousand.
SELECT 'HAVING, 10 rows', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) < 10) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'HAVING, half of the groups', toUInt64OrZero(extract(explain, '\\bi\\[[^\\]]*?(\\d+)\\]')) BETWEEN 45000 AND 55000
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) < 10) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT a.item AS item FROM big AS a, big AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.item) < 10) AS i WHERE o.item = i.item;

SELECT 'EXCEPT ALL, 10 rows', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i WHERE o.item = i.item;

SELECT 'INTERSECT ALL, 10 rows', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big INTERSECT ALL SELECT item FROM offsets) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'INTERSECT ALL, half of the smallest input', toUInt64OrZero(extract(explain, '\\bi\\[[^\\]]*?(\\d+)\\]'))
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big INTERSECT ALL SELECT item FROM offsets) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT item FROM big INTERSECT ALL SELECT item FROM offsets) AS i WHERE o.item = i.item;

SELECT 'EXCEPT ALL, 10 rows, subquery first', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) AS i, other AS o WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

SELECT 'UNION ALL and GROUP BY above EXCEPT ALL, 20 rows', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM (SELECT item FROM big EXCEPT ALL SELECT item FROM minus10) UNION ALL SELECT item FROM tiny) GROUP BY item) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- `tiny` can remove at most 10 rows, so the subquery has at least 99990 rows.
SELECT 'EXCEPT ALL, 99990 rows', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- The subquery keeps almost all or all of the 100 thousand rows, and the join of `other` and `tiny` has 4 thousand.
-- With `max_rows_in_join` a hash table built from the subquery is an error.
SELECT 'EXCEPT ALL, three tables, subquery first', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM (SELECT item FROM big EXCEPT ALL SELECT item FROM tiny) AS i, other AS o, tiny AS t WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'EXCEPT ALL, three tables, subquery last', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item SETTINGS max_rows_in_join = 50000;

SELECT 'INTERSECT ALL, three tables, subquery first', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM (SELECT item FROM big INTERSECT ALL SELECT item FROM big) AS i, other AS o, tiny AS t WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'INTERSECT ALL, three tables, subquery last', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big INTERSECT ALL SELECT item FROM big) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big INTERSECT ALL SELECT item FROM big) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item SETTINGS max_rows_in_join = 50000;

SELECT 'HAVING, three tables, subquery first', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM (SELECT item FROM big GROUP BY item HAVING count() > 0) AS i, other AS o, tiny AS t WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'HAVING, three tables, subquery last', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big GROUP BY item HAVING count() > 0) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, tiny AS t, (SELECT item FROM big GROUP BY item HAVING count() > 0) AS i WHERE o.category = t.item AND t.item < 5 AND o.item = i.item SETTINGS max_rows_in_join = 50000;

-- The number of rows of a plain `UNION ALL` is a sum, not a range.
SELECT 'UNION ALL', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM big UNION ALL SELECT item FROM tiny) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- The number of rows that an earlier run measured, 100 thousand, replaces the middle of the range, although it is larger.
SELECT 'not measured', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM (SELECT item FROM big INTERSECT ALL SELECT item FROM big) UNION ALL SELECT item FROM tiny) GROUP BY item) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SET collect_hash_table_stats_during_joins = 1;
SET use_hash_table_stats_for_join_reordering = 1;
SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM (SELECT item FROM big INTERSECT ALL SELECT item FROM big) UNION ALL SELECT item FROM tiny) GROUP BY item) AS i WHERE o.item = i.item;
SELECT 'measured', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM (SELECT item FROM big INTERSECT ALL SELECT item FROM big) UNION ALL SELECT item FROM tiny) GROUP BY item) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- A row count that was measured before the data shrank counts up to the most possible rows of now.
SELECT count() FROM other AS o, (SELECT item FROM shrunk GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item SETTINGS query_plan_join_swap_table = 'false';
SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM shrunk INTERSECT ALL SELECT item FROM big) GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item SETTINGS query_plan_join_swap_table = 'false';
SELECT count() FROM other AS o, (SELECT item FROM shrunk EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.item = i.item SETTINGS query_plan_join_swap_table = 'false';
SELECT 'HAVING, measured', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM shrunk GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'HAVING above INTERSECT ALL, measured', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM shrunk INTERSECT ALL SELECT item FROM big) GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
TRUNCATE TABLE shrunk;
INSERT INTO shrunk SELECT number FROM numbers(10000);
SELECT 'HAVING, measured before the data shrank', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM shrunk GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'HAVING above INTERSECT ALL, measured before the data shrank', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM (SELECT item FROM shrunk INTERSECT ALL SELECT item FROM big) GROUP BY item HAVING count() > 0) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT 'EXCEPT ALL, measured before the data shrank', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT count() FROM other AS o, (SELECT item FROM shrunk EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.item = i.item)
WHERE explain LIKE '%⋈%' LIMIT 1;
SELECT count() FROM other AS o, (SELECT item FROM shrunk EXCEPT ALL SELECT item FROM tiny) AS i WHERE o.item = i.item SETTINGS max_rows_in_join = 50000;

DROP TABLE big;
DROP TABLE other;
DROP TABLE tiny;
DROP TABLE minus10;
DROP TABLE offsets;
DROP TABLE shrunk;
