-- A subquery with a join and `HAVING`, or with `UNION ALL`, `INTERSECT ALL` or `EXCEPT ALL`, has a row estimate in the
-- join above it. Without the estimate, `query_plan_join_swap_table = 'auto'` cannot compare the sides, and the join
-- keeps the written order and builds its hash table from the large table `sales`. In the plans below, except the last
-- one, `sales` must be the first (probe) table.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
SET explain_query_plan_default = 'legacy';
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS sales;
DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS items_without_statistics;

CREATE TABLE sales (item UInt64, price UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE items (item UInt64, category UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE items_without_statistics (item UInt64, category UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

INSERT INTO sales SELECT number % 1000, number FROM numbers(100000);
INSERT INTO items SELECT number, number % 10 FROM numbers(1000);
INSERT INTO items_without_statistics SELECT number, number % 10 FROM numbers(1000);

SELECT '-- HAVING above a join';
EXPLAIN SELECT count() FROM (SELECT a.item AS item FROM items AS a, items AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.category) > 5) AS i, sales WHERE i.item = sales.item;
SELECT count() FROM (SELECT a.item AS item FROM items AS a, items AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.category) > 5) AS i, sales WHERE i.item = sales.item;

SELECT '-- UNION ALL';
EXPLAIN SELECT count() FROM (SELECT item FROM items UNION ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;
SELECT count() FROM (SELECT item FROM items UNION ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;

SELECT '-- INTERSECT ALL';
EXPLAIN SELECT count() FROM (SELECT item FROM sales INTERSECT ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;
SELECT count() FROM (SELECT item FROM sales INTERSECT ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;

SELECT '-- EXCEPT ALL';
EXPLAIN SELECT count() FROM (SELECT item FROM items EXCEPT ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;
SELECT count() FROM (SELECT item FROM items EXCEPT ALL SELECT category FROM items) AS i, sales WHERE i.item = sales.item;

-- Without column statistics the number of groups is unknown, and the join keeps the written order: `sales` is second.
SELECT '-- HAVING without statistics';
EXPLAIN SELECT count() FROM (SELECT a.item AS item FROM items_without_statistics AS a, items_without_statistics AS b WHERE a.item = b.item GROUP BY a.item HAVING sum(b.category) > 5) AS i, sales WHERE i.item = sales.item;

DROP TABLE sales;
DROP TABLE items;
DROP TABLE items_without_statistics;
