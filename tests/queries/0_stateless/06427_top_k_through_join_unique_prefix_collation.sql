-- Tags: no-fasttest
-- Reason: COLLATE needs ICU
-- a and A are two groups but tie under the collation, so a collated key proves nothing

SET explain_query_plan_default = 'legacy', enable_parallel_replicas = 0, query_plan_max_limit_for_top_k_optimization = 0;
SET query_plan_top_k_through_join_with_ties = 0;

CREATE TABLE l (id UInt64, name String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (id UInt64, x Int64) ENGINE = MergeTree ORDER BY tuple();

SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT l.name, r.x FROM (SELECT name, min(id) AS id FROM l GROUP BY name) AS l LEFT JOIN r ON r.id = l.id
    ORDER BY l.name COLLATE 'en-u-ks-level2', r.x LIMIT 1);
SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN
    SELECT l.name, l.id, r.x FROM (SELECT id, min(name) AS name FROM l GROUP BY id) AS l LEFT JOIN r ON r.id = l.id
    ORDER BY l.name COLLATE 'en-u-ks-level2', l.id, r.x LIMIT 1);

DROP TABLE l;
DROP TABLE r;
