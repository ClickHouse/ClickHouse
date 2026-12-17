-- top-k goes below a left or right join by a unique leading part of the sort key

SET explain_query_plan_default = 'legacy';
SET query_plan_top_k_through_join = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = false, query_plan_optimize_join_order_randomize = 0,
    query_plan_max_limit_for_top_k_optimization = 0, query_plan_read_in_order_through_join = 0,
    enable_join_runtime_filters = 0, enable_lazy_columns_replication = 0,
    query_plan_optimize_lazy_materialization = 0, enable_parallel_replicas = 0,
    use_top_k_dynamic_filtering = 0, use_skip_indexes_for_top_k = 0;

DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS c;
DROP TABLE IF EXISTS fl;
DROP TABLE IF EXISTS fr;

CREATE TABLE items (id UInt64, name String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE facts (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, 'c'), (4, 'c');
INSERT INTO facts VALUES (10, 2), (11, 2), (12, 3), (13, 1), (14, 4);

SELECT 'unique prefix', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id, fact.id LIMIT 3);
SELECT item.name, item.id, fact.id
FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
ORDER BY item.name, item.id, fact.id LIMIT 3 OFFSET 1;

SELECT 'right join', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT item.name, item.id, fact.id
    FROM facts AS fact RIGHT JOIN (SELECT id, min(name) AS name FROM items GROUP BY id) AS item ON fact.k = item.id
    ORDER BY item.name, item.id, fact.id LIMIT 3);
SELECT item.name, item.id, fact.id
FROM facts AS fact RIGHT JOIN (SELECT id, min(name) AS name FROM items GROUP BY id) AS item ON fact.k = item.id
ORDER BY item.name, item.id, fact.id LIMIT 3;

-- b2 and b3 tie on name, a pushed limit could keep b2 and lose fact 10
SELECT 'not unique', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT item.name, fact.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, fact.id LIMIT 2);
SELECT item.name, fact.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
ORDER BY item.name, fact.id LIMIT 2;

SELECT 'with ties', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES);
SELECT * FROM (
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES)
ORDER BY ALL;

SELECT 'with ties not unique', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT item.name, item.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES);

-- the first join repeats a.id, so the limit goes on a, not between the joins
CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE b (id UInt64, aid UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE c (bid UInt64, score Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO a VALUES (1), (2), (2);
INSERT INTO b VALUES (10, 1), (20, 1), (30, 2);
INSERT INTO c VALUES (10, 99), (20, 1), (30, 5);

SELECT 'chain';
SELECT trimRight(explain) FROM (EXPLAIN actions = 0
    SELECT a.id, b.id, c.score
    FROM (SELECT DISTINCT id FROM a) AS a LEFT JOIN b ON a.id = b.aid LEFT JOIN c ON b.id = c.bid
    ORDER BY a.id, c.score, b.id LIMIT 1)
WHERE explain LIKE '%Join%' OR explain LIKE '%Sorting%' OR explain LIKE '%Limit%' OR explain LIKE '%Distinct%' OR explain LIKE '%ReadFrom%';
SELECT a.id, b.id, c.score
FROM (SELECT DISTINCT id FROM a) AS a LEFT JOIN b ON a.id = b.aid LEFT JOIN c ON b.id = c.bid
ORDER BY a.id, c.score, b.id LIMIT 1;

-- grouping keeps nan and -nan apart but sorting ties them, so a float key proves nothing
CREATE TABLE fl (f Float64, id UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE fr (id UInt64, x Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fl VALUES (nan, 1), (-nan, 2);
INSERT INTO fr VALUES (1, 5), (2, 1);

SELECT 'float', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT l.f, r.x FROM (SELECT f, min(id) AS id FROM fl GROUP BY f) AS l LEFT JOIN fr AS r ON r.id = l.id
    ORDER BY l.f, r.x LIMIT 1);
SELECT l.f, r.x FROM (SELECT f, min(id) AS id FROM fl GROUP BY f) AS l LEFT JOIN fr AS r ON r.id = l.id
ORDER BY l.f, r.x LIMIT 1;

SELECT 'float then unique id', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT l.f, l.id, r.x FROM (SELECT id, min(f) AS f FROM fl GROUP BY id) AS l LEFT JOIN fr AS r ON r.id = l.id
    ORDER BY l.f, l.id, r.x LIMIT 1);
SELECT l.f, l.id, r.x FROM (SELECT id, min(f) AS f FROM fl GROUP BY id) AS l LEFT JOIN fr AS r ON r.id = l.id
ORDER BY l.f, l.id, r.x LIMIT 1;

DROP TABLE items;
DROP TABLE facts;
DROP TABLE a;
DROP TABLE b;
DROP TABLE c;
DROP TABLE fl;
DROP TABLE fr;
