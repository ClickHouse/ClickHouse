-- top-k goes below a left or right join by a unique leading part of the sort key

SET explain_query_plan_default = 'legacy', enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
SET query_plan_join_swap_table = false, query_plan_optimize_join_order_randomize = 0, query_plan_max_limit_for_top_k_optimization = 0;
SET query_plan_top_k_through_join_with_ties = 0;

CREATE TABLE items (id UInt64, name String, f Float64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE facts (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tags (fact UInt64, score Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO items VALUES (1, 'a', nan), (2, 'b', -nan), (3, 'b', 1), (4, 'c', 2), (4, 'c', 2);
INSERT INTO facts VALUES (10, 2), (11, 2), (12, 3), (13, 1), (14, 4);
INSERT INTO tags VALUES (10, 99), (11, 1), (12, 5);

-- the first join repeats item.id, so the limit goes on the items, not between the joins
SELECT arrayStringConcat(groupArray(extract(explain, '\\w+')), ' ') FROM (EXPLAIN
    SELECT item.id, fact.id, tag.score
    FROM facts AS fact RIGHT JOIN (SELECT DISTINCT id FROM items) AS item ON fact.k = item.id LEFT JOIN tags AS tag ON tag.fact = fact.id
    ORDER BY item.id DESC, tag.score, fact.id LIMIT 1 OFFSET 2)
WHERE match(explain, '^ *(Join|Limit|Sorting|ReadFrom)');
SELECT item.id, fact.id, tag.score
FROM facts AS fact RIGHT JOIN (SELECT DISTINCT id FROM items) AS item ON fact.k = item.id LEFT JOIN tags AS tag ON tag.fact = fact.id
ORDER BY item.id DESC, tag.score, fact.id LIMIT 1 OFFSET 2;

-- no limit below the join: items 2 and 3 tie on name, and a float key ties nan with -nan
SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, fact.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id ORDER BY item.name, fact.id LIMIT 2);
SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.name, item.id FROM items AS item LEFT JOIN facts AS fact ON fact.k = item.id ORDER BY item.name, item.id LIMIT 2 WITH TIES);
SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT item.f, fact.id FROM (SELECT f, min(id) AS id FROM items GROUP BY f) AS item LEFT JOIN facts AS fact ON fact.k = item.id
    ORDER BY item.f NULLS FIRST, fact.id LIMIT 1);

DROP TABLE items;
DROP TABLE facts;
DROP TABLE tags;
