-- RENAME COLUMN is refused if it changes an expression that has an alias with the old or the new name of the column
-- (a name could refer to the alias instead of the column, or the other way around), or a name inside a subquery.

-- An alias with the new name is visible at a reference to the column.
DROP TABLE IF EXISTS t_default;
CREATE TABLE t_default (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS u) + c1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_default (c0, c1) VALUES (1, 10);
ALTER TABLE t_default RENAME COLUMN c1 TO u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_default (c0, c1) VALUES (1, 10);
SELECT 'default', c2 FROM t_default;
DROP TABLE t_default;

DROP TABLE IF EXISTS t_materialized;
CREATE TABLE t_materialized (c0 Int64, c1 Int64, c2 Int64 MATERIALIZED (c0 * 2 AS w) + c1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_materialized (c0, c1) VALUES (2, 8);
ALTER TABLE t_materialized RENAME COLUMN c1 TO w; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_materialized (c0, c1) VALUES (2, 8);
SELECT 'materialized', c2 FROM t_materialized;
DROP TABLE t_materialized;

DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (c0 Int64, c1 Int64, c2 Int64 ALIAS (c0 AS v) + c1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_alias (c0, c1) VALUES (1, 10);
ALTER TABLE t_alias RENAME COLUMN c1 TO v; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'alias', c2 FROM t_alias;
DROP TABLE t_alias;

DROP TABLE IF EXISTS t_memory;
CREATE TABLE t_memory (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS u) + c1) ENGINE = Memory;
INSERT INTO t_memory (c0, c1) VALUES (1, 10);
ALTER TABLE t_memory RENAME COLUMN c1 TO u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'memory', c2 FROM t_memory;
DROP TABLE t_memory;

-- The defaults of all columns share their aliases.
DROP TABLE IF EXISTS t_across;
CREATE TABLE t_across (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS u) + 1, c3 Int64 DEFAULT c1 * 100) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_across (c0, c1) VALUES (1, 10);
ALTER TABLE t_across RENAME COLUMN c1 TO u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'across', c2, c3 FROM t_across;
DROP TABLE t_across;

-- An alias inside a lambda is visible inside it.
DROP TABLE IF EXISTS t_lambda_alias;
CREATE TABLE t_lambda_alias (c1 Int64, arr Array(Int64), c2 Int64 DEFAULT arrayMap(x -> (x + 1 AS b) * c1, arr)[1]) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lambda_alias (c1, arr) VALUES (10, [1]);
ALTER TABLE t_lambda_alias RENAME COLUMN c1 TO b; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'lambda alias', c2 FROM t_lambda_alias;
DROP TABLE t_lambda_alias;

-- A name that meant an alias with the old name, or the field of an alias.
DROP TABLE IF EXISTS t_old_alias;
CREATE TABLE t_old_alias (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS c1) + c1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_old_alias (c0, c1) VALUES (1, 10);
ALTER TABLE t_old_alias RENAME COLUMN c1 TO v; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_old_alias (c0, c1) VALUES (1, 10);
SELECT 'old alias', c2 FROM t_old_alias;
DROP TABLE t_old_alias;

DROP TABLE IF EXISTS t_alias_field;
CREATE TABLE t_alias_field (`x.y` Int64, c2 Int64 DEFAULT (CAST(tuple(5), 'Tuple(y Int64)') AS x).y * 0 + x.y) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_alias_field RENAME COLUMN `x.y` TO `x.z`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_alias_field (`x.y`) VALUES (100);
SELECT 'alias field', c2 FROM t_alias_field;
DROP TABLE t_alias_field;

DROP TABLE IF EXISTS t_dotted_alias;
CREATE TABLE t_dotted_alias (`a.b.c` Int64, c2 Int64 DEFAULT (CAST(tuple(5), 'Tuple(c Int64)') AS `a.b`).c + `a.b`.c + `a.b.c`) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_dotted_alias (`a.b.c`) VALUES (100);
ALTER TABLE t_dotted_alias RENAME COLUMN `a.b.c` TO `a.b.d`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'dotted alias', c2 FROM t_dotted_alias;
DROP TABLE t_dotted_alias;

-- An alias is resolved again where it is used: in `z`, the renamed `b` would refer to the alias `b`.
DROP TABLE IF EXISTS t_outer_definition;
CREATE TABLE t_outer_definition (a Int64, c2 Int64 DEFAULT ((a + 1 AS z) * 10 AS b) + z) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_outer_definition (a) SELECT 5;
ALTER TABLE t_outer_definition RENAME COLUMN a TO b; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'outer definition', c2 FROM t_outer_definition;
DROP TABLE t_outer_definition;

-- A name inside a subquery refers to a column of the tables of the subquery.
DROP TABLE IF EXISTS t_subquery_local;
CREATE TABLE t_subquery_local (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 YEAR WHERE x < (SELECT max(x) FROM (SELECT 100 AS x, 1 AS u));
ALTER TABLE t_subquery_local RENAME COLUMN x TO u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'subquery local', position(create_table_query, 'WHERE x < (SELECT max(x) FROM (SELECT 100 AS x, 1 AS u))') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 't_subquery_local';
DROP TABLE t_subquery_local;

-- Renames that do not change an expression with such an alias.
DROP TABLE IF EXISTS t_unused_alias;
CREATE TABLE t_unused_alias (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS u) + 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_unused_alias (c0, c1) VALUES (1, 10);
ALTER TABLE t_unused_alias RENAME COLUMN c1 TO u;
INSERT INTO t_unused_alias (c0, u) VALUES (1, 10);
SELECT 'unused alias', c2 FROM t_unused_alias;
DROP TABLE t_unused_alias;

-- An alias inside a subquery belongs to the subquery.
DROP TABLE IF EXISTS t_subquery_alias;
CREATE TABLE t_subquery_alias (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 YEAR WHERE x < (SELECT 1 AS u);
ALTER TABLE t_subquery_alias RENAME COLUMN x TO u;
SELECT 'subquery alias', position(create_table_query, 'WHERE u < (SELECT 1 AS u)') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 't_subquery_alias';
DROP TABLE t_subquery_alias;

DROP TABLE IF EXISTS t_separate_scopes;
CREATE TABLE t_separate_scopes (c0 Int64, x Int64, d Date, c2 Int64 DEFAULT (c0 AS u) + 1, c3 Int64 TTL d + toIntervalDay(x)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_separate_scopes RENAME COLUMN x TO u;
INSERT INTO t_separate_scopes (c0, u, d, c3) VALUES (1, 10, '2100-01-01', 7);
SELECT 'separate scopes', c2, c3 FROM t_separate_scopes;
DROP TABLE t_separate_scopes;

DROP TABLE IF EXISTS t_other_name;
CREATE TABLE t_other_name (c0 Int64, c1 Int64, c2 Int64 DEFAULT (c0 AS u) + c1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_other_name (c0, c1) VALUES (1, 10);
ALTER TABLE t_other_name RENAME COLUMN c1 TO z;
INSERT INTO t_other_name (c0, z) VALUES (1, 10);
SELECT 'other name', c2 FROM t_other_name;
DROP TABLE t_other_name;

-- No alias, and a column name that starts with a dot.
DROP TABLE IF EXISTS t_leading_dot;
CREATE TABLE t_leading_dot (c0 Int64, `.x` Int64, c2 Int64 DEFAULT c0 + `.x`) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_leading_dot (c0, `.x`) VALUES (1, 10);
ALTER TABLE t_leading_dot RENAME COLUMN `.x` TO y;
INSERT INTO t_leading_dot (c0, y) VALUES (2, 20);
SELECT 'leading dot', c2 FROM t_leading_dot ORDER BY c0;
DROP TABLE t_leading_dot;
