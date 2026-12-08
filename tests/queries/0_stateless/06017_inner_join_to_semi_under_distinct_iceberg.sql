-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: requires `IcebergLocal` (USE_AVRO)
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET allow_insert_into_iceberg = 1;
SET allow_experimental_iceberg_compaction = 0;
SET iceberg_delete_data_on_drop = 1;
SET async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06017_inner_join_to_semi_under_distinct_iceberg/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

CREATE TABLE fact (k Int64, v Int64)
ENGINE = IcebergLocal((SELECT concat(path, 'fact/') FROM iceberg_path), 'Parquet')
SETTINGS allow_experimental_iceberg_compaction = 0;
CREATE TABLE dim (k Int64, b Int64)
ENGINE = IcebergLocal((SELECT concat(path, 'dim/') FROM iceberg_path), 'Parquet')
SETTINGS allow_experimental_iceberg_compaction = 0;

INSERT INTO fact SELECT number % 100, number FROM numbers(10000);
INSERT INTO dim SELECT number % 50, number % 7 FROM numbers(200);

SELECT 'distinct over the right side';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k) WHERE explain LIKE '%Strictness%';
SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k ORDER BY dim.b;

SELECT 'group by the left side with max';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT fact.k % 3 AS g, max(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g) WHERE explain LIKE '%Strictness%';
SELECT fact.k % 3 AS g, max(fact.v), uniqExact(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g ORDER BY g;
SELECT fact.k % 3 AS g, max(fact.v), uniqExact(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g ORDER BY g
SETTINGS query_plan_convert_inner_join_to_semi_under_distinct = 0;

SELECT 'count depends on duplicates';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT dim.b, count() FROM fact JOIN dim ON fact.k = dim.k GROUP BY dim.b) WHERE explain LIKE '%Strictness%';

DROP TABLE fact;
DROP TABLE dim;
