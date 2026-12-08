-- The definition of a parameterized view is analyzed when the view is created, like the one of an ordinary view:
-- tables get the database, CTE references stay as written.

SET enable_materialized_cte = 1;

CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t SELECT number FROM numbers(1, 5);
INSERT INTO t2 VALUES (2), (4), (5);

-- The same name in the other database, with other data.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t2 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t2 VALUES (1);

CREATE VIEW pv_where AS SELECT x FROM t WHERE x >= {lo:UInt64} AND x IN t2 ORDER BY x;

CREATE VIEW pv_cte AS
WITH
    p AS (SELECT x FROM t WHERE x < {hi:UInt64}),
    m AS MATERIALIZED (SELECT x, rand64() AS r FROM t WHERE x >= {lo:UInt64})
SELECT a.x, a.r = b.r AS equal FROM m AS a INNER JOIN m AS b ON a.x = b.x WHERE a.x IN p ORDER BY a.x;

-- A call of another parameterized view with constant arguments.
CREATE VIEW pv_nested AS SELECT x * 10 AS y FROM pv_where(lo = 3) WHERE x < {hi:UInt64} ORDER BY y;

SELECT name, replaceAll(as_select, currentDatabase(), 'default')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'pv\\_%' ORDER BY name;

SELECT 'pv_where';
SELECT * FROM pv_where(lo = 3);
SELECT 'pv_cte';
SELECT * FROM pv_cte(lo = 2, hi = 5);
SELECT countIf(explain LIKE '%MaterializingCTE (%') FROM (EXPLAIN SELECT * FROM pv_cte(lo = 2, hi = 5));
SELECT 'pv_nested';
SELECT * FROM pv_nested(hi = 5);

-- A view depends on the parameterized view that it calls.
DROP TABLE pv_where SETTINGS check_referential_table_dependencies = 1; -- { serverError HAVE_DEPENDENT_OBJECTS }

DETACH TABLE pv_where;
DETACH TABLE pv_cte;
DETACH TABLE pv_nested;
ATTACH TABLE pv_where;
ATTACH TABLE pv_cte;
ATTACH TABLE pv_nested;

-- Ordinary views in the other database that call them. The views read the same tables when that database is current.
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.w_where AS SELECT x FROM pv_where(lo = 3) ORDER BY x;
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.w_cte AS SELECT x, equal FROM pv_cte(lo = 2, hi = 5) ORDER BY x;
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.w_nested AS SELECT y FROM pv_nested(hi = 5) ORDER BY y;

USE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT 'w_where';
SELECT * FROM w_where;
SELECT 'w_cte';
SELECT * FROM w_cte;
SELECT countIf(explain LIKE '%MaterializingCTE (%') FROM (EXPLAIN SELECT * FROM w_cte);
SELECT 'w_nested';
SELECT * FROM w_nested;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
