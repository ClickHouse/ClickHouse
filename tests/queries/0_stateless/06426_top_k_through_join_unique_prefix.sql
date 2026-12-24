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
DROP TABLE IF EXISTS tags;

CREATE TABLE items (id UInt64, name String, f Float64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE facts (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tags (fact UInt64, score Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO items VALUES (1, 'a', nan), (2, 'b', -nan), (3, 'b', 1), (4, 'c', 2), (4, 'c', 2);
INSERT INTO facts VALUES (10, 2), (11, 2), (12, 3), (13, 1), (14, 4);
INSERT INTO tags VALUES (10, 99), (11, 1), (12, 5);

SELECT 'unique prefix', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id, fact.id LIMIT 3 OFFSET 1);
SELECT item.name, item.id, fact.id
FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
ORDER BY item.name, item.id, fact.id LIMIT 3 OFFSET 1;

SELECT 'right join', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, item.id, fact.id
    FROM facts AS fact RIGHT JOIN (SELECT id, min(name) AS name FROM items GROUP BY id) AS item ON fact.k = item.id
    ORDER BY item.name, item.id, fact.id LIMIT 3);
SELECT item.name, item.id, fact.id
FROM facts AS fact RIGHT JOIN (SELECT id, min(name) AS name FROM items GROUP BY id) AS item ON fact.k = item.id
ORDER BY item.name, item.id, fact.id LIMIT 3;

-- items 2 and 3 tie on name, a plain limit could keep item 3 and lose fact 10, so the pushed limit keeps the ties
SELECT 'not unique', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, fact.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, fact.id LIMIT 2);
SELECT item.name, fact.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
ORDER BY item.name, fact.id LIMIT 2;

SELECT 'with ties', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES);
SELECT * FROM (
    SELECT item.name, item.id, fact.id
    FROM (SELECT id, min(name) AS name FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES)
ORDER BY ALL;

SELECT 'with ties not unique', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, item.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.name, item.id LIMIT 2 WITH TIES);

-- the first join repeats item.id, so the limit goes on the items, not between the joins
SELECT 'chain';
SELECT trimRight(explain) FROM (EXPLAIN
    SELECT item.id, fact.id, tag.score
    FROM (SELECT DISTINCT id FROM items) AS item LEFT JOIN facts AS fact ON fact.k = item.id LEFT JOIN tags AS tag ON tag.fact = fact.id
    ORDER BY item.id DESC, tag.score, fact.id LIMIT 1 OFFSET 2)
WHERE explain LIKE '%Join%' OR explain LIKE '%Sorting%' OR explain LIKE '%Limit%' OR explain LIKE '%Distinct%' OR explain LIKE '%ReadFrom%';
SELECT item.id, fact.id, tag.score
FROM (SELECT DISTINCT id FROM items) AS item LEFT JOIN facts AS fact ON fact.k = item.id LEFT JOIN tags AS tag ON tag.fact = fact.id
ORDER BY item.id DESC, tag.score, fact.id LIMIT 1 OFFSET 2;

-- grouping keeps nan and -nan apart but sorting ties them, so a float key proves nothing and the limit keeps the ties
SELECT 'float', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.f, fact.id FROM (SELECT f, min(id) AS id FROM items GROUP BY f) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.f NULLS FIRST, fact.id LIMIT 1);
SELECT item.f, fact.id FROM (SELECT f, min(id) AS id FROM items GROUP BY f) AS item LEFT JOIN facts AS fact ON fact.k = item.id
ORDER BY item.f NULLS FIRST, fact.id LIMIT 1;

SELECT 'float then unique id', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.f, item.id, fact.id FROM (SELECT id, min(f) AS f FROM items GROUP BY id) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.f NULLS FIRST, item.id, fact.id LIMIT 1);

DROP TABLE items;
DROP TABLE facts;
DROP TABLE tags;
