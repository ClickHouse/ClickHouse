-- Tags: no-fasttest
-- Reason: COLLATE needs ICU
-- a collated key does not prove the sort prefix unique, a unique key after it does

SET explain_query_plan_default = 'legacy';
SET query_plan_top_k_through_join = 1, join_use_nulls = 0;
SET query_plan_join_swap_table = false, query_plan_optimize_join_order_randomize = 0,
    query_plan_max_limit_for_top_k_optimization = 0, query_plan_read_in_order_through_join = 0,
    enable_join_runtime_filters = 0, enable_lazy_columns_replication = 0,
    query_plan_optimize_lazy_materialization = 0, enable_parallel_replicas = 0,
    use_top_k_dynamic_filtering = 0, use_skip_indexes_for_top_k = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (id UInt64, name String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (id UInt64, x Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l VALUES (1, 'a'), (2, 'A'), (3, 'b');
INSERT INTO r VALUES (1, 5), (2, 1), (3, 0);

-- 'a' and 'A' are two groups but tie under the case-insensitive collation
SELECT 'collated key', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT l.name, r.x FROM (SELECT name, min(id) AS id FROM l GROUP BY name) AS l LEFT JOIN r ON r.id = l.id
    ORDER BY l.name COLLATE 'en-u-ks-level2', r.x LIMIT 1);
SELECT l.name, r.x FROM (SELECT name, min(id) AS id FROM l GROUP BY name) AS l LEFT JOIN r ON r.id = l.id
ORDER BY l.name COLLATE 'en-u-ks-level2', r.x LIMIT 1;

SELECT 'collated key then unique id', countIf(explain LIKE '%Sorting%') FROM (EXPLAIN actions = 0
    SELECT l.name, l.id, r.x FROM (SELECT id, min(name) AS name FROM l GROUP BY id) AS l LEFT JOIN r ON r.id = l.id
    ORDER BY l.name COLLATE 'en-u-ks-level2', l.id, r.x LIMIT 1);
SELECT l.name, l.id, r.x FROM (SELECT id, min(name) AS name FROM l GROUP BY id) AS l LEFT JOIN r ON r.id = l.id
ORDER BY l.name COLLATE 'en-u-ks-level2', l.id, r.x LIMIT 1;

DROP TABLE l;
DROP TABLE r;
