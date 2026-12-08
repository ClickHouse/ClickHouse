-- The names of a view definition are resolved by the analyzer when the view is created:
-- a table gets the database that is current at that moment, a CTE reference stays as written.

CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1), (2), (3);
INSERT INTO t2 VALUES (2);

-- The same names in the other database, with other data.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t2 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (100);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t2 VALUES (100);

-- Tables in `FROM`, `JOIN`, a subquery and as an operand of `IN`.
CREATE VIEW v_tables AS SELECT x FROM t WHERE x IN t2 OR x IN (SELECT x + 1 FROM t2 AS s INNER JOIN t USING (x)) ORDER BY x;

-- A CTE that is referenced before it is declared.
CREATE VIEW v_forward AS WITH a AS (SELECT x FROM b WHERE x > 1), b AS (SELECT x FROM t) SELECT x FROM a ORDER BY x;

-- A CTE with the name of an existing table: the CTE is read.
CREATE VIEW v_shadow AS WITH t2 AS (SELECT x + 10 AS x FROM t) SELECT x FROM t2 WHERE x IN (SELECT x FROM t2 WHERE x > 11) ORDER BY x;

-- Tables in `WITH` expressions that nothing uses.
CREATE VIEW v_unused AS WITH (SELECT max(x) FROM t2) AS unused, 1 IN t2 AS unused_in SELECT x FROM t ORDER BY x;

-- The right operand of `IN` is an alias of a table: the name of the table is stored.
CREATE VIEW v_alias AS WITH t2 AS tbl SELECT x FROM t WHERE x IN tbl ORDER BY x;

SELECT name, replaceAll(as_select, currentDatabase(), 'default')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v\\_%' ORDER BY name;

SELECT 'v_tables';
SELECT * FROM v_tables;
SELECT 'v_forward';
SELECT * FROM v_forward;
SELECT 'v_shadow';
SELECT * FROM v_shadow;
SELECT 'v_unused';
SELECT * FROM v_unused;
SELECT 'v_alias';
SELECT * FROM v_alias;

-- The views read the same tables when another database is current.
USE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT 'v_tables';
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_tables;
SELECT 'v_forward';
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_forward;
SELECT 'v_shadow';
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_shadow;
SELECT 'v_unused';
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_unused;
SELECT 'v_alias';
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_alias;

USE {CLICKHOUSE_DATABASE:Identifier};

-- The CTE `c` is read from two places, and `t` inside it is a table in one of them and a CTE in the other,
-- so no stored text is right for both.
SELECT 'two ways';
WITH c AS (SELECT x FROM t)
SELECT (SELECT max(x) FROM c) AS a, (WITH t AS (SELECT 7 AS x) SELECT max(x) FROM c) AS b;

CREATE VIEW v_two_ways AS
WITH c AS (SELECT x FROM t)
SELECT (SELECT max(x) FROM c) AS a, (WITH t AS (SELECT 7 AS x) SELECT max(x) FROM c) AS b; -- { serverError AMBIGUOUS_IDENTIFIER }

-- A definition that cannot be analyzed is rejected.
CREATE VIEW v_unknown AS SELECT x FROM t WHERE x IN (SELECT x FROM unknown_table); -- { serverError UNKNOWN_TABLE }
CREATE VIEW v_unknown (x UInt64) AS SELECT x FROM unknown_table; -- { serverError UNKNOWN_TABLE }
CREATE VIEW v_unknown AS WITH unused AS (SELECT x FROM unknown_table) SELECT x FROM t; -- { serverError UNKNOWN_TABLE }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
