-- https://github.com/ClickHouse/ClickHouse/issues/113711
-- A view keeps the references to its CTEs, so a `MATERIALIZED` CTE read through the view is materialized once.

SET enable_materialized_cte = 1;

CREATE VIEW v_materialized AS
WITH c AS MATERIALIZED (SELECT number AS k, rand64() AS r FROM numbers(3))
SELECT a.k, a.r = b.r AS equal FROM c AS a INNER JOIN c AS b ON a.k = b.k ORDER BY a.k;

SELECT 'materialized';
SELECT * FROM v_materialized;
SELECT countIf(explain LIKE '%MaterializingCTE (%') FROM (EXPLAIN SELECT * FROM v_materialized);
SELECT replaceAll(create_table_query, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'v_materialized';

DETACH TABLE v_materialized;
ATTACH TABLE v_materialized;

SELECT 'materialized, after attach';
SELECT * FROM v_materialized;
SELECT countIf(explain LIKE '%MaterializingCTE (%') FROM (EXPLAIN SELECT * FROM v_materialized);
SELECT replaceAll(create_table_query, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'v_materialized';

-- A CTE that is not materialized also stays a reference in the stored definition.
CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1), (2), (3);

CREATE VIEW v_plain AS
WITH c AS (SELECT x FROM t WHERE x > 1)
SELECT a.x, b.x AS y FROM c AS a INNER JOIN c AS b ON a.x = b.x ORDER BY a.x;

SELECT 'plain';
SELECT * FROM v_plain;
SELECT replaceAll(create_table_query, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'v_plain';

DETACH TABLE v_plain;
ATTACH TABLE v_plain;

SELECT 'plain, after attach';
SELECT * FROM v_plain;
SELECT replaceAll(create_table_query, currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'v_plain';
