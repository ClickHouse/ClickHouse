-- top-k goes below a join by a leading part of the sort key, with ties unless it is unique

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

CREATE TABLE items (id UInt64, name String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE facts (item UInt64, id UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tags (fact UInt64, score UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, 'c');
INSERT INTO facts VALUES (1, 30), (2, 20), (3, 10);
INSERT INTO tags VALUES (30, 5), (20, 9), (10, 1);

-- items 2 and 3 tie on name, a plain limit below the join could lose fact 10
SELECT 'ties', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, f.id LIMIT 1 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');
SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, f.id LIMIT 1 OFFSET 1;

SELECT 'right join', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.name, f.id FROM facts AS f RIGHT JOIN items AS i ON f.item = i.id ORDER BY i.name, f.id LIMIT 1 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');
SELECT i.name, f.id FROM facts AS f RIGHT JOIN items AS i ON f.item = i.id ORDER BY i.name, f.id LIMIT 1 OFFSET 1;

SELECT 'unique', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.name, f.id FROM (SELECT id, any(name) AS name FROM items GROUP BY id) AS i LEFT JOIN facts AS f ON f.item = i.id
    ORDER BY i.name, i.id, f.id LIMIT 1 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');
SELECT i.name, f.id FROM (SELECT id, any(name) AS name FROM items GROUP BY id) AS i LEFT JOIN facts AS f ON f.item = i.id
ORDER BY i.name, i.id, f.id LIMIT 1 OFFSET 1;

-- a float key does not prove that its rows differ in the sort
SELECT 'float', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.x, f.id FROM (SELECT toFloat64(id) AS x FROM items GROUP BY x) AS i LEFT JOIN facts AS f ON f.item = toUInt64(i.x)
    ORDER BY i.x, f.id LIMIT 1 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');

SELECT 'outer ties', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name LIMIT 2 WITH TIES)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');
SELECT count() FROM (SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name LIMIT 2 WITH TIES);

-- the limit above the first join keeps its ties below that join too
SELECT 'chain', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT i.name, f.id, t.score FROM items AS i LEFT JOIN facts AS f ON f.item = i.id LEFT JOIN tags AS t ON t.fact = f.id
    ORDER BY i.name, t.score, f.id LIMIT 1 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES)');
SELECT i.name, f.id, t.score FROM items AS i LEFT JOIN facts AS f ON f.item = i.id LEFT JOIN tags AS t ON t.fact = f.id
ORDER BY i.name, t.score, f.id LIMIT 1 OFFSET 1;

-- the ties cross blocks and parts, same rows as without the pushed limit
INSERT INTO items SELECT number + 10, toString(number % 5) FROM numbers(500);
INSERT INTO facts SELECT number % 500 + 10, 10000 - number FROM numbers(1500);
SELECT sum(cityHash64(*)) FROM (SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, f.id LIMIT 30 OFFSET 20)
SETTINGS max_block_size = 7;
SELECT sum(cityHash64(*)) FROM (SELECT i.name, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, f.id LIMIT 30 OFFSET 20)
SETTINGS max_block_size = 7, query_plan_top_k_through_join = 0;

DROP TABLE items;
DROP TABLE facts;
DROP TABLE tags;
