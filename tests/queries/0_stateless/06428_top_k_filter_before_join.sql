-- top-k by a prefix that is not proven unique filters the hash table side of the join

SET explain_query_plan_default = 'legacy';
SET query_plan_top_k_through_join = 1, use_top_k_dynamic_filtering = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = 'true', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'parallel_hash',
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, max_block_size = 1000;

DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS facts;

CREATE TABLE items (id UInt64, k UInt64, name String, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE facts (id UInt64, item UInt64, b UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO items SELECT number, number % 50, leftPad(toString(number % 50), 3, '0'), number % 50 FROM numbers(5000);
INSERT INTO facts SELECT number, number % 5000, cityHash64(number) % 1000 FROM numbers(20000);

-- the rows with the cutoff key in later blocks stay, one of them has the best b
SELECT 'integer', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b, i.id LIMIT 3 OFFSET 2);
SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b, i.id LIMIT 3 OFFSET 2;

SELECT 'descending', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k DESC, f.b DESC, i.id LIMIT 3);
SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k DESC, f.b DESC, i.id LIMIT 3;

-- the query of the issue: only the first key of the prefix is compared
SELECT 'string', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.name, i.id, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, i.id, f.id LIMIT 3 OFFSET 1);
SELECT i.name, i.id, f.id FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.name, i.id, f.id LIMIT 3 OFFSET 1;

SELECT 'with ties', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.k, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b LIMIT 2 WITH TIES);
SELECT k, b, count() FROM (
    SELECT i.k AS k, f.b AS b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b LIMIT 2 WITH TIES)
GROUP BY ALL ORDER BY ALL;

SELECT 'nullable key', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.n, f.b LIMIT 3);

SELECT 'whole key', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, i.id LIMIT 3);

SELECT 'unique prefix', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.k, f.b FROM (SELECT k, min(id) AS id FROM items GROUP BY k) AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b LIMIT 3);

SELECT 'probe side', countIf(explain LIKE '%Top-K filter before JOIN%') FROM (EXPLAIN
    SELECT i.id, f.b FROM items AS i LEFT JOIN facts AS f ON f.item = i.id ORDER BY i.k, f.b LIMIT 3
    SETTINGS query_plan_join_swap_table = 'false');

DROP TABLE items;
DROP TABLE facts;
