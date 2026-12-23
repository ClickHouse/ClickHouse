-- A reference to a materialized CTE must not expose the virtual columns of its temporary table:
-- they would shadow an alias or an outer column with the same name.
SET enable_automatic_cte_materialization = 1, enable_parallel_replicas = 0;

WITH 'expected' AS _table, t AS (SELECT sum(number) AS s FROM numbers(2))
SELECT _table, s FROM t
SETTINGS prefer_column_name_to_alias = 1;

SELECT _table,
    (WITH t AS (SELECT sum(number) AS s FROM numbers(2))
     SELECT a.s FROM t AS a CROSS JOIN t AS b WHERE _table = 'wanted')
FROM (SELECT 'wanted' AS _table)
SETTINGS allow_experimental_correlated_subqueries = 1;

WITH t AS (SELECT sum(number) AS s FROM numbers(2))
SELECT _database FROM t AS a, t AS b; -- { serverError UNKNOWN_IDENTIFIER }

WITH t AS MATERIALIZED (SELECT sum(number) AS s FROM numbers(2))
SELECT _table FROM t SETTINGS enable_materialized_cte = 1; -- { serverError UNKNOWN_IDENTIFIER }
