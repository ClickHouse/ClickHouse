-- An unquoted compound name reads the alias with that dotted name when nothing else in the scope has the name.
SELECT [1, 2] AS `n.a`, length(n.a), n.a.size0;
SELECT 1 AS `a.b.c`, a.b.c;
SELECT CAST((1, 2), 'Tuple(x UInt8, y UInt8)') AS `n.t`, n.t.y;
WITH [1, 2] AS `n.a` SELECT (SELECT length(n.a));
SELECT [1, 2] AS `n.a`, arrayMap(x -> x + length(n.a), [10]);
SELECT CAST(tuple(1), 'Tuple(b UInt8)') AS `n.a`, 2 AS `n.a.b`, n.a.b AS r;
SELECT [1, 2] AS `n.a`, length(n.a) SETTINGS prefer_column_name_to_alias = 1;
SELECT length(n.a) AS `n.a`; -- { serverError UNKNOWN_IDENTIFIER }

-- Inside its own body an alias is not visible, and that lookup must not be reused for the later references.
WITH [1, 2] AS `n.a` SELECT (SELECT (length(n.a) + 10 AS `n.a`, n.a + 1)) SETTINGS enable_identifier_resolve_cache = 1;
WITH [1, 2] AS `n.a` SELECT (SELECT (length(n.a) + 10 AS `n.a`, n.a + 1)) SETTINGS enable_identifier_resolve_cache = 0;
WITH [1, 2] AS `n.a` SELECT (SELECT (range(n.a.size0 + 1) AS `n.a`, n.a.size0)) SETTINGS enable_identifier_resolve_cache = 1;
WITH [1, 2] AS `n.a` SELECT (SELECT (range(n.a.size0 + 1) AS `n.a`, n.a.size0)) SETTINGS enable_identifier_resolve_cache = 0;

-- What resolves elsewhere keeps its binding: a column with that name, a qualified column, an alias of the first part.
SELECT [9] AS `n.a`, n.a AS unquoted, `n.a` AS quoted FROM (SELECT [5, 6, 7] AS `n.a`);
SELECT sum(number) AS `t.number` FROM numbers(3) AS t WHERE t.number > 0;
SELECT CAST(tuple(5), 'Tuple(a UInt8)') AS n, 7 AS `n.a`, n.a AS unquoted;

-- A default reads a computed column with a dot in its name by the unquoted name.
DROP TABLE IF EXISTS t_dotted_default;
CREATE TABLE t_dotted_default (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], x UInt64 DEFAULT length(n.a))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_dotted_default (k) VALUES (1);
INSERT INTO t_dotted_default (k) SETTINGS prefer_column_name_to_alias = 1 VALUES (2);
INSERT INTO t_dotted_default (k, `n.a`) VALUES (3, [5, 6, 7]);
SELECT * FROM t_dotted_default ORDER BY k;
DROP TABLE t_dotted_default;

-- The same for a part written before the columns were added.
DROP TABLE IF EXISTS t_dotted_default_old_part;
CREATE TABLE t_dotted_default_old_part (k UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_dotted_default_old_part VALUES (1);
ALTER TABLE t_dotted_default_old_part ADD COLUMN `n.a` Array(UInt8) DEFAULT [1, 2], ADD COLUMN x UInt64 DEFAULT length(n.a);
SELECT x FROM t_dotted_default_old_part;
SELECT * FROM t_dotted_default_old_part;
DROP TABLE t_dotted_default_old_part;

-- An alias written outside a lambda reads the dotted alias, not an argument of the lambda that uses it.
SELECT [1, 2] AS `n.a`, n.a AS v, arrayMap(n -> v, [CAST(tuple(9), 'Tuple(a UInt8)')]);
SELECT [1, 2] AS `n.a`, arrayMap(n -> n.a, [CAST(tuple(9), 'Tuple(a UInt8)')]);
-- Only the compound names that read a dotted alias skip the argument.
SELECT [1, 2] AS `n.a`, n.a.size0 AS v, arrayMap(n -> v, [CAST(tuple([7, 8, 9]), 'Tuple(a Array(UInt8))')]);
WITH n.a AS v, 1 AS `n.b` SELECT arrayMap(n -> v, [CAST(tuple(9), 'Tuple(a UInt8)')]);
WITH n + 1 AS v SELECT [1, 2] AS `n.a`, arrayMap(n -> v, [5]);
-- A lambda argument with a dotted name does not capture such an alias body either; the lambda body itself still reads it.
SELECT [1, 2] AS `n.a`, n.a AS v, arrayMap(`n.a` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 1;
SELECT [1, 2] AS `n.a`, n.a AS v, arrayMap(`n.a` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 0;
SELECT [1, 2] AS `n.a`, `n.a` AS v, arrayMap(`n.a` -> v, [9]);
SELECT [1, 2] AS `n.a`, arrayMap(`n.a` -> `n.a` + 1, [9]);
-- The same when the alias is named by a shorter dotted prefix of the argument name.
SELECT CAST(tuple(1), 'Tuple(b UInt8)') AS `n.a`, n.a.b AS v, arrayMap(`n.a.b` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 1;
SELECT CAST(tuple(1), 'Tuple(b UInt8)') AS `n.a`, n.a.b AS v, arrayMap(`n.a.b` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 0;
SELECT CAST(tuple(1), 'Tuple(b UInt8)') AS `n.a`, `n.a`.b AS v, arrayMap(`n.a.b` -> v, [9]);
-- A spelling that cannot read the shorter dotted alias still reads the argument.
WITH `n.a.b` AS v, 1 AS `n.a` SELECT arrayMap(`n.a.b` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 1;
WITH `n.a.b` AS v, 1 AS `n.a` SELECT arrayMap(`n.a.b` -> v, [9]) SETTINGS enable_identifier_resolve_cache = 0;
WITH n.`a.b` AS v, 1 AS `n.a` SELECT arrayMap(`n.a.b` -> v, [9]);
