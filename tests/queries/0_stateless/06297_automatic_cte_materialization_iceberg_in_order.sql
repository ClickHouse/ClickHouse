-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

-- A `GROUP BY` over a table with a sorting key other than `MergeTree` (here an `Iceberg` table with `ORDER BY`) can be
-- done in order (`optimize_aggregation_in_order`), so a reference reading only a prefix stops early: such a CTE is
-- inlined instead of being materialized automatically.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;
-- CI randomizes it, and any context enabling it makes a CTE inlined.
SET optimize_aggregation_in_order = 0;
SET allow_nondeterministic_engine_arguments = 1;
SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06297_automatic_cte_materialization_iceberg_in_order/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE sorted (n Int64) ENGINE = IcebergLocal((SELECT path || 'sorted/' FROM iceberg_path), 'Parquet') ORDER BY n;
CREATE TABLE unsorted (n Int64) ENGINE = IcebergLocal((SELECT path || 'unsorted/' FROM iceberg_path), 'Parquet');
INSERT INTO sorted SELECT number FROM numbers(10);
INSERT INTO unsorted SELECT number FROM numbers(10);

SELECT 'sorted, in order: inlined';
SELECT count() FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM sorted GROUP BY n)
    SELECT n, c FROM t LIMIT 1
    UNION ALL
    SELECT n, c FROM t LIMIT 1
    SETTINGS optimize_aggregation_in_order = 1
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'sorted, not in order: materialized';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM sorted GROUP BY n)
    SELECT n, c FROM t LIMIT 1
    UNION ALL
    SELECT n, c FROM t LIMIT 1
    SETTINGS optimize_aggregation_in_order = 0
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'unsorted, in order: materialized';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM unsorted GROUP BY n)
    SELECT n, c FROM t LIMIT 1
    UNION ALL
    SELECT n, c FROM t LIMIT 1
    SETTINGS optimize_aggregation_in_order = 1
)
WHERE explain LIKE '%MaterializingCTE %';

DROP TABLE sorted;
DROP TABLE unsorted;
