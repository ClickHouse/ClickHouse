-- https://github.com/ClickHouse/ClickHouse/issues/106923
-- A subquery whose projection has two output columns with the same name backed by
-- different expressions must not corrupt values when the subquery is wrapped in an
-- outer SELECT *. Previously, the outer matcher resolved both same-named columns to a
-- single column identifier, so one value (often a constant) overwrote the other.

SET enable_analyzer = 1;

-- Original report: non-matched RIGHT JOIN row must default BOTH left-side columns,
-- including the constant one, even when wrapped in a subquery. The two queries must
-- return identical rows.
SELECT 1, * FROM (SELECT 2 AS x, 1) AS a RIGHT JOIN (SELECT 3 AS y) AS b ON y = x;
SELECT * FROM (SELECT 1, * FROM (SELECT 2 AS x, 1) AS a RIGHT JOIN (SELECT 3 AS y) AS b ON y = x);

-- FULL JOIN: the non-matched row must default the constant left column too.
SELECT * FROM (SELECT 1, * FROM (SELECT 2 AS x, 1) AS a FULL JOIN (SELECT 3 AS y) AS b ON y = x) ORDER BY 4;

-- LEFT JOIN (https://github.com/ClickHouse/ClickHouse/issues/106923): the bug is join-agnostic.
-- Here the non-preserved (right) side carries the duplicate-named constant: the non-matched row
-- must default the right-side constant column even when wrapped. The two queries must agree.
SELECT 1, * FROM (SELECT 2 AS x) AS a LEFT JOIN (SELECT 1, 3 AS y) AS b ON y = x;
SELECT * FROM (SELECT 1, * FROM (SELECT 2 AS x) AS a LEFT JOIN (SELECT 1, 3 AS y) AS b ON y = x);

-- No join needed: outer constant column collides by name with a starred subquery column.
SELECT * FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`));

-- Both duplicate-named columns non-constant: still must keep both values.
SELECT * FROM (SELECT materialize(7) AS q, * FROM (SELECT 2 AS x, materialize(0) AS q));

-- An extra wrapping level must not reintroduce the collision.
SELECT * FROM (SELECT * FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)));

-- Harmless duplicate names (same value referenced twice) must stay correct.
SELECT * FROM (SELECT number, number FROM numbers(2)) ORDER BY 1;

-- Same column name from different sources must stay correct (distinct identifiers).
SELECT * FROM (SELECT t1.*, t2.* FROM (SELECT 1 AS k, 7 AS v) t1 JOIN (SELECT 1 AS k, 9 AS v) t2 ON t1.k = t2.k);

-- Reading a single duplicate-named column by name still binds to the first occurrence.
SELECT `7` FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`));

-- Redefinition must be preserved (https://github.com/ClickHouse/ClickHouse/issues/14739):
-- an explicit alias after `*` shadows the same-named starred column.
DROP TABLE IF EXISTS t04327;
CREATE TABLE t04327 ENGINE = Memory AS SELECT 'base' AS my_field;
SELECT my_field FROM (SELECT *, 'redefined' AS my_field FROM t04327);
SELECT my_field FROM (SELECT 'redefined' AS my_field, * FROM t04327);
SELECT my_field FROM (SELECT *, 'redefined' AS my_field FROM (SELECT * FROM t04327));
DROP TABLE t04327;

-- A pending table/CTE column alias list `... AS s(a, b, c)` renames every column to a unique
-- alias, so disambiguation must not record the stale pre-override names: the outer `SELECT *`
-- header must be the alias list, not the inner duplicate names.
SELECT * FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) AS s(a, x, b);
SELECT a, x, b FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) AS s(a, x, b);

-- A later explicit alias only shadows a same-named column produced by `*`. Two independently
-- listed same-named columns are distinct and must keep both values, even when one carries an
-- explicit alias.
SELECT * FROM (SELECT materialize(1), materialize(2) AS `1`);
SELECT * FROM (SELECT materialize(100) AS a, * FROM (SELECT materialize(1) AS a, materialize(2) AS b));
-- `* APPLY f` lists `f(c)` expressions, not starred columns, so the alias does not shadow them either.
SELECT * FROM (SELECT * APPLY toString, materialize('r') AS `toString(a)` FROM (SELECT materialize(1) AS a));

-- A union used as a subquery exposes its column names from the first branch. When the first
-- branch has duplicate names backed by different expressions, an outer `SELECT *` must keep both
-- values instead of collapsing them; the duplicate display names are preserved.
SELECT * FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1;
SELECT * FROM (SELECT * FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`)))) ORDER BY 1;

-- A union maps values by position across branches but names them from the first branch, so equal
-- first-branch expressions do NOT make the duplicate positions interchangeable: the `5, 6` branch
-- must stay `5, 6`, not collapse to `5, 5`.
SELECT * FROM ((SELECT number, number FROM numbers(2)) UNION ALL (SELECT 5, 6)) ORDER BY 1;

-- A nested union as the first branch of an outer union still keeps both values, and must not leak
-- the generated internal name into the outer header (the names come recursively from the first
-- branch). Both a value form and a DESCRIBE header form are checked.
SELECT * FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1, 2;
DESCRIBE (SELECT * FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))));
-- Mixed union modes keep the first branch a genuine UnionNode (no flattening); the leaf first
-- branch's duplicate names are disambiguated so the outer SELECT * keeps `7, 0`, not `7, 7`.
SELECT * FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION DISTINCT (SELECT 8, 8)) UNION ALL (SELECT 9, 9)) ORDER BY 1, 2;
-- Header forms for the genuine nested-UnionNode (mixed-mode) first branch: the leaf duplicate names
-- are disambiguated through the inner union, so the outer header keeps both `7` display names (no
-- internal `7_1` leak), `COLUMNS('^7$')` selects both, and `7_1` stays unaddressable.
SELECT * FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION DISTINCT (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1, 2;
DESCRIBE (SELECT * FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION DISTINCT (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))));
SELECT COLUMNS('^7$') FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION DISTINCT (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1, 2;
SELECT COLUMNS('^7_1$') FROM (((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION DISTINCT (SELECT 1, 2)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))); -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }

-- The disambiguation renames duplicates only internally: an outer name-sensitive matcher must see
-- the original display names, so `COLUMNS('^7$')` selects BOTH `7` columns (values 7 and 0), and
-- the generated internal name `7_1` is not user-addressable.
SELECT COLUMNS('^7$') FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`));
SELECT COLUMNS('^7_1$') FROM (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)); -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }

-- A reused MATERIALIZED CTE is materialized into a temporary table whose storage columns carry the
-- (internally disambiguated) names, but the user-visible header must still show both `7` display
-- names: the generated internal name `7_1` must not leak, and a name-sensitive `COLUMNS('^7$')`
-- matcher over the CTE must match BOTH `7` columns while `7_1` stays unaddressable.
SELECT * FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t UNION ALL SELECT * FROM t) ORDER BY 1, 2, 3 SETTINGS enable_materialized_cte = 1;
DESCRIBE (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t UNION ALL SELECT * FROM t) SETTINGS enable_materialized_cte = 1;
SELECT COLUMNS('^7$') FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1;
SELECT COLUMNS('^7_1$') FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1; -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }

-- Disambiguation renames duplicates only internally so the planner addresses each distinctly; the
-- generated name (`7_1`) must NOT be user-addressable on the direct-identifier path either. A direct
-- reference to the original name binds to the first occurrence, and a reference to the generated
-- name is an unknown identifier. Covered for a plain subquery, a union subquery, and a reused
-- materialized CTE (all three table-expression surfaces direct identifier resolution sees).
SELECT `7` FROM (SELECT 7, * FROM (SELECT materialize(0) AS `7`));
SELECT `7_1` FROM (SELECT 7, * FROM (SELECT materialize(0) AS `7`)); -- { serverError UNKNOWN_IDENTIFIER }
SELECT `7` FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1;
SELECT `7_1` FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))); -- { serverError UNKNOWN_IDENTIFIER }
SELECT `7` FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1;
SELECT `7_1` FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1; -- { serverError UNKNOWN_IDENTIFIER }

-- The display-name sidecar is parallel to the projection columns, so it must be reset whenever the
-- projection is rewritten. The `IN`-to-join rewrite resolves a duplicate-name subquery, then clears
-- and re-resolves it under a single generated `__subquery_column_*`; a stale sidecar would map that
-- generated name back to `7` and mark it hidden, so the rewritten subquery could not resolve its own
-- column (UNKNOWN_IDENTIFIER). The rewrite must succeed and return correct membership: row 0 builds
-- the tuple `(7, 0)` which matches the subquery's single row, row 1 builds `(8, 0)` which does not.
-- (The membership is computed in a subquery and ordered in the outer query, because the rewritten
-- correlated subquery cannot itself carry an ORDER BY.)
SELECT m FROM (SELECT number, (number + 7, materialize(0)) IN (SELECT 7, * FROM (SELECT materialize(0) AS `7`)) AS m FROM numbers(2)) ORDER BY number SETTINGS rewrite_in_to_join = 1, allow_experimental_correlated_subqueries = 1;
SELECT m FROM (SELECT number, (number + 7, materialize(0)) NOT IN (SELECT 7, * FROM (SELECT materialize(0) AS `7`)) AS m FROM numbers(2)) ORDER BY number SETTINGS rewrite_in_to_join = 1, allow_experimental_correlated_subqueries = 1;
-- After the rewrite the disambiguated subquery is still addressable normally: the generated internal
-- name `7_1` must remain non-bindable on the direct-identifier path.
SELECT `7_1` FROM (SELECT 7, * FROM (SELECT materialize(0) AS `7`)) SETTINGS rewrite_in_to_join = 1; -- { serverError UNKNOWN_IDENTIFIER }

-- The unqualified `COLUMNS(name)` list matcher resolves each listed identifier as a direct reference
-- (one column per name, like `SELECT name`), not as a name-pattern expansion like `COLUMNS('regexp')`
-- or `t.COLUMNS(name)`. This list-vs-pattern difference is independent of duplicate-name
-- disambiguation: a plain cross join with two same-named columns already shows `COLUMNS(a)` returning
-- the single first-bound column while the pattern form returns both.
SELECT COLUMNS(a) FROM (SELECT 1 AS a) t1, (SELECT 2 AS a) t2;
SELECT COLUMNS('^a$') FROM (SELECT 1 AS a) t1, (SELECT 2 AS a) t2;
-- For a disambiguated subquery the list matcher therefore binds the original name to the first
-- occurrence (value-correct, matching plain `SELECT q`), while the pattern and qualified forms select
-- both display-named columns. The generated internal name is not addressable through the list matcher
-- either, on any of the plain / union / materialized-CTE surfaces.
SELECT q FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q));
SELECT COLUMNS(q) FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q));
SELECT COLUMNS('^q$') FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q));
SELECT s.COLUMNS(q) FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q)) AS s;
SELECT COLUMNS(q_1) FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q)); -- { serverError UNKNOWN_IDENTIFIER }
SELECT COLUMNS(`7`) FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))) ORDER BY 1;
SELECT COLUMNS(`7_1`) FROM ((SELECT 7, * FROM (SELECT materialize(0) AS `7`)) UNION ALL (SELECT 9, * FROM (SELECT materialize(1) AS `9`))); -- { serverError UNKNOWN_IDENTIFIER }
SELECT COLUMNS(`7`) FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1;
SELECT COLUMNS(`7_1`) FROM (WITH t AS MATERIALIZED (SELECT 7, * FROM (SELECT 2 AS x, materialize(0) AS `7`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1; -- { serverError UNKNOWN_IDENTIFIER }

-- The unflatten-nested prefix path (`SELECT n` over flattened `n.x` columns) builds a synthetic
-- `nested(...)` tuple by iterating the table-expression columns directly. A generated internal name
-- of a disambiguated duplicate (e.g. `n.x_1`) must be excluded so it does not leak its `_1` suffix as
-- a tuple field; the first display-named occurrence still contributes its field. The prefix resolves
-- to the first occurrence value, exactly like the direct reference of the display name `n.x`.
SELECT n FROM (SELECT [1] AS `n.x`, * FROM (SELECT [2] AS `n.x`));
SELECT toTypeName(n) FROM (SELECT [1] AS `n.x`, * FROM (SELECT [2] AS `n.x`));
SELECT `n.x_1` FROM (SELECT [1] AS `n.x`, * FROM (SELECT [2] AS `n.x`)); -- { serverError UNKNOWN_IDENTIFIER }
-- A distinct nested field alongside the duplicate is still exposed (only the hidden duplicate is dropped).
SELECT n FROM (SELECT [1] AS `n.x`, [9] AS `n.y`, * FROM (SELECT [2] AS `n.x`));
SELECT toTypeName(n) FROM (SELECT [1] AS `n.x`, [9] AS `n.y`, * FROM (SELECT [2] AS `n.x`));
-- A non-duplicate flattened nested column still resolves through the prefix path unchanged.
SELECT n FROM (SELECT [1] AS `n.x`, [2] AS `n.y`);
-- Same hidden-name exclusion on the union and materialized-CTE nested-prefix surfaces.
SELECT n FROM ((SELECT [1] AS `n.x`, * FROM (SELECT [2] AS `n.x`)) UNION ALL (SELECT [3] AS `n.x`, * FROM (SELECT [4] AS `n.x`))) ORDER BY 1;
SELECT n FROM (WITH t AS MATERIALIZED (SELECT [1] AS `n.x`, * FROM (SELECT [2] AS `n.x`)) SELECT * FROM t) SETTINGS enable_materialized_cte = 1;

-- Under `analyzer_compatibility_multiple_joins_qualify_column_names` a multi-join top-level
-- projection qualifies its column names. A disambiguated duplicate carries the same qualifier as
-- its siblings, so the generated internal name never reaches the header and the header is the same
-- one the query had before the duplicate was disambiguated.
DESCRIBE (SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT 2 AS x, materialize(9) AS q)) AS s JOIN (SELECT 1 AS q) AS t ON 1 JOIN (SELECT 1 AS z) AS u ON 1) SETTINGS analyzer_compatibility_multiple_joins_qualify_column_names = 1;

-- NATURAL JOIN keys are the names a user sees: the generated internal name of a disambiguated
-- duplicate (`q_1`) is never a key, on either side, through a UNION or a materialized CTE.
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l NATURAL JOIN (SELECT materialize(3) AS q_1) AS rr;
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l CROSS JOIN (SELECT materialize(3) AS q_1) AS rr;
DESCRIBE (SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l NATURAL JOIN (SELECT materialize(3) AS q_1) AS rr);
SELECT * FROM (SELECT materialize(3) AS q_1) AS l NATURAL JOIN (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS rr;
SELECT * FROM ((SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) UNION ALL (SELECT 5, 6)) AS l NATURAL JOIN (SELECT materialize(3) AS q_1) AS rr ORDER BY ALL;
WITH t AS MATERIALIZED (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q))
SELECT * FROM t NATURAL JOIN (SELECT materialize(3) AS q_1) AS rr UNION ALL SELECT * FROM t NATURAL JOIN (SELECT materialize(3) AS q_1) AS rr
SETTINGS enable_materialized_cte = 1;
-- A common display name is a key exactly like in an explicit USING, and so is a genuine `q_1` of another joined table.
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l NATURAL JOIN (SELECT materialize(1) AS q) AS rr;
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l JOIN (SELECT materialize(1) AS q) AS rr USING (q);
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l JOIN (SELECT arrayJoin([4, 5]) AS q_1) AS x ON 1 NATURAL JOIN (SELECT materialize(4) AS q_1) AS rr ORDER BY ALL;
SELECT * FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q)) AS l JOIN (SELECT arrayJoin([4, 5]) AS q_1) AS x ON 1 JOIN (SELECT materialize(4) AS q_1) AS rr USING (q_1) ORDER BY ALL;
-- A qualified matcher over a `USING` join expands both duplicates.
SELECT s.* FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q, 1 AS k)) AS s INNER JOIN (SELECT 1 AS k) AS t USING (k);
SELECT s.COLUMNS('q') FROM (SELECT materialize(7) AS q, * FROM (SELECT materialize(0) AS q, 1 AS k)) AS s INNER JOIN (SELECT 1 AS k) AS t USING (k);
-- Only the key takes the `USING` supertype; its duplicate keeps its own value and type.
SELECT tuple(s.*), toTypeName(tuple(s.*)) FROM (SELECT materialize(toUInt8(1)) AS q, * FROM (SELECT materialize(toUInt8(2)) AS q)) AS s INNER JOIN (SELECT toUInt64(1) AS q) AS t USING (q);

-- Column qualification is decided on the display name, so a disambiguated duplicate gets the same
-- label it has without disambiguation.
DESCRIBE (SELECT * FROM (SELECT 1 AS q) AS t JOIN (SELECT materialize(1) AS q, * FROM (SELECT materialize(9) AS q)) AS s ON 1);
SELECT * FROM (SELECT 1 AS q) AS t JOIN (SELECT materialize(1) AS q, * FROM (SELECT materialize(9) AS q)) AS s ON 1;
DESCRIBE (SELECT *, 5 AS q_1 FROM (SELECT materialize(1) AS q, * FROM (SELECT materialize(9) AS q)) AS s);

-- A typo hint never suggests a generated internal name: `value_2` is closer to the hidden `value_1` than to `value`.
SELECT value_2 AS typo_hint_04327 FROM (SELECT 7 AS value, * FROM (SELECT materialize(0) AS value)); -- { serverError UNKNOWN_IDENTIFIER }
SYSTEM FLUSH LOGS query_log;
SELECT count(), countIf(exception LIKE '%Maybe you meant%'), countIf(position(exception, 'value_1') > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionBeforeStart' AND query LIKE '%typo\_hint\_04327%';

-- The wrapped `JOIN ... USING` shape of https://github.com/ClickHouse/ClickHouse/issues/118986 returns the unwrapped rows.
DROP TABLE IF EXISTS t1_118986;
DROP TABLE IF EXISTS t2_118986;
CREATE TABLE t1_118986 (a Int32) ENGINE = Memory;
CREATE TABLE t2_118986 (a Int32) ENGINE = Memory;
INSERT INTO t1_118986 VALUES (1), (2), (3);
INSERT INTO t2_118986 VALUES (2), (3), (4);
SELECT a, t1.a, t2.a FROM t1_118986 AS t1 FULL OUTER JOIN t2_118986 AS t2 USING (a) ORDER BY ALL;
SELECT * FROM (SELECT a, t1.a, t2.a FROM t1_118986 AS t1 FULL OUTER JOIN t2_118986 AS t2 USING (a)) ORDER BY ALL;
DROP TABLE t1_118986;
DROP TABLE t2_118986;

-- Equal expressions over two identical table expressions are different columns.
SELECT * FROM numbers(1, 1) RIGHT JOIN numbers(1, 1) ON 0 SETTINGS joined_subquery_requires_alias = 0;
SELECT * FROM (SELECT * FROM numbers(1, 1) RIGHT JOIN numbers(1, 1) ON 0) SETTINGS joined_subquery_requires_alias = 0;
SELECT * FROM (SELECT materialize(1) AS x) ALL LEFT JOIN (SELECT materialize(1) AS x) ON 0 SETTINGS joined_subquery_requires_alias = 0;
SELECT * FROM (SELECT * FROM (SELECT materialize(1) AS x) ALL LEFT JOIN (SELECT materialize(1) AS x) ON 0) SETTINGS joined_subquery_requires_alias = 0;

-- A correlated union subquery whose first branch repeats a name.
SELECT o.number, (SELECT max(number) FROM ((SELECT number, o.number FROM numbers(10, 1)) UNION ALL (SELECT 20, o.number))) FROM numbers(2) AS o ORDER BY 1 SETTINGS allow_correlated_subqueries = 1;

-- The tuple of a scalar subquery names its elements as without the renaming of duplicate columns.
SELECT (SELECT 7 AS q, * FROM (SELECT materialize(0) AS q, 9 AS q_1)).q_1;
SELECT (SELECT 1 AS a, 2 AS b, * FROM (SELECT materialize(3) AS a, materialize(4) AS b)).b_2;
SELECT (SELECT 7 AS q, * FROM (SELECT materialize(0) AS q, 9 AS q_1) UNION DISTINCT SELECT 7, 0, 9).q_1;
SELECT toTypeName((SELECT 7 AS q, * FROM (SELECT materialize(0) AS q, 9 AS q_1))) SETTINGS print_pretty_type_names = 0;
DESCRIBE (SELECT (SELECT 1 AS a, 2 AS b, * FROM (SELECT materialize(3) AS a, materialize(4) AS b)) AS t) SETTINGS print_pretty_type_names = 0;

-- Scalar subqueries that differ only in the display names of their columns are different scalars.
SELECT (SELECT 7, * FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`)).`7_1_2`, (SELECT 7, `7` AS `7_2`, `7_1` FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`)).`7_2`;
SELECT (SELECT 7, `7` AS `7_2`, `7_1` FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`)).`7_2`, (SELECT 7, * FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`)).`7_1_2`;
SELECT toTypeName((SELECT 7, * FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`) UNION DISTINCT SELECT 7, 0, 9)), toTypeName((SELECT 7, `7` AS `7_2`, `7_1` FROM (SELECT materialize(0) AS `7`, materialize(9) AS `7_1`) UNION DISTINCT SELECT 7, 0, 9)) SETTINGS print_pretty_type_names = 0;

-- The set of `IN` has the same name on the initiator and on the shards.
SELECT number, (number, number) IN (SELECT a, a FROM (SELECT materialize(1) AS a) UNION ALL SELECT a, a FROM (SELECT materialize(2) AS a)) FROM remote('127.0.0.1,127.0.0.1', numbers(3)) ORDER BY ALL SETTINGS prefer_localhost_replica = 0;
SELECT number, (number, number + 1) IN (SELECT 1 AS a, * FROM (SELECT materialize(2) AS a)) FROM remote('127.0.0.1,127.0.0.1', numbers(3)) ORDER BY ALL SETTINGS prefer_localhost_replica = 0;
SELECT number, (number, number + 1) IN (SELECT * FROM (SELECT 1 AS a, * FROM (SELECT materialize(2) AS a))) FROM remote('127.0.0.1,127.0.0.1', numbers(3)) ORDER BY ALL SETTINGS prefer_localhost_replica = 0;
