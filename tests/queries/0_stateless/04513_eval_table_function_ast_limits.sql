-- Tags: no-old-analyzer
-- no-old-analyzer: `eval` requires the analyzer.

-- The generated query is analyzed with the generated query's own SETTINGS, so its set operation modes
-- and AST size limits behave the same as when the query is executed directly.
-- See https://github.com/ClickHouse/ClickHouse/pull/110211

SET allow_experimental_eval_table_function = 1;

-- The set operation modes are resolved from the generated query's own SETTINGS, so an inner
-- `union_default_mode = 'DISTINCT'` normalizes an ambiguous UNION the same way it would when the
-- query is executed directly, even though the outer default would reject it.
SELECT count() FROM eval('SELECT 1 AS n UNION SELECT 1 AS n SETTINGS union_default_mode = ''DISTINCT''');
SELECT count() FROM eval('SELECT 1 AS n UNION SELECT 1 AS n'); -- { serverError EXPECTED_ALL_OR_DISTINCT }

-- INTERSECT / EXCEPT default modes are likewise resolved from the generated query's own SETTINGS.
-- These modes live in separate branches of `SelectIntersectExceptQueryVisitor`, so the inner
-- `intersect_default_mode` / `except_default_mode = 'ALL'` must win over the outer `'DISTINCT'`,
-- keeping duplicates exactly as when the query is executed directly. INTERSECT ALL of [1,1,2] and
-- [1,1,3] keeps two 1s; EXCEPT ALL of [1,1,1,2] and [1] keeps 1,1,2.
SELECT count() FROM eval('SELECT arrayJoin([1, 1, 2]) AS n INTERSECT SELECT arrayJoin([1, 1, 3]) AS n SETTINGS intersect_default_mode = ''ALL''') SETTINGS intersect_default_mode = 'DISTINCT';
SELECT count() FROM eval('SELECT arrayJoin([1, 1, 1, 2]) AS n EXCEPT SELECT arrayJoin([1]) AS n SETTINGS except_default_mode = ''ALL''') SETTINGS except_default_mode = 'DISTINCT';

-- The AST size limits `max_ast_elements` / `max_ast_depth` apply to the generated query, same as when
-- it is executed directly, so a tiny outer query cannot smuggle a huge or deep AST past them.
SELECT count() FROM eval('SELECT 1 + 2 + 3 + 4 + 5 + 6 + 7 + 8 + 9 + 10') SETTINGS max_ast_elements = 30; -- { serverError TOO_BIG_AST }
-- The outer query itself fits into `max_ast_depth = 15`, so only the deeper generated query is rejected.
SELECT count() FROM eval('SELECT 1') SETTINGS max_ast_depth = 15;
SELECT count() FROM eval('SELECT ((((((((((1 + 1) + 1) + 1) + 1) + 1) + 1) + 1) + 1) + 1) + 1)') SETTINGS max_ast_depth = 15; -- { serverError TOO_DEEP_AST }
-- The limits are read after the generated query's own SETTINGS are applied, so an inner SETTINGS clause
-- controls its own AST size limits, both to tighten and to relax them.
SELECT count() FROM eval('SELECT 1 + 2 + 3 + 4 + 5 SETTINGS max_ast_elements = 5'); -- { serverError TOO_BIG_AST }
SELECT * FROM eval('SELECT 1 + 2 + 3 + 4 + 5 + 6 + 7 + 8 + 9 + 10 AS big SETTINGS max_ast_elements = 100000') SETTINGS max_ast_elements = 30;
-- The size limits are checked after the global `WITH` aliases are expanded (as in a direct query), so a
-- global CTE that stays small before expansion but grows past `max_ast_elements` once it is inlined into
-- every UNION branch is rejected, instead of slipping through the pre-expansion check.
SELECT count() FROM eval('WITH 1+2+3+4+5+6+7+8+9+10+11+12+13+14+15 AS big SELECT big UNION ALL SELECT big UNION ALL SELECT big UNION ALL SELECT big UNION ALL SELECT big UNION ALL SELECT big UNION ALL SELECT big UNION ALL SELECT big SETTINGS max_ast_elements = 100'); -- { serverError TOO_BIG_AST }

-- `enforce_strict_identifier_format` applies to the generated query, same as when it is executed
-- directly, so moving the query text into `eval` does not get a rejected identifier accepted.
SELECT * FROM eval('SELECT 1 AS "bad-name"') SETTINGS enforce_strict_identifier_format = 1; -- { serverError BAD_ARGUMENTS }
-- It is read after the generated query's own SETTINGS are applied, so an inner clause enables it.
SELECT * FROM eval('SELECT 1 AS "bad-name" SETTINGS enforce_strict_identifier_format = 1') SETTINGS enforce_strict_identifier_format = 0; -- { serverError BAD_ARGUMENTS }
-- It is checked after the construction settings are materialized, so an identifier that only the
-- generated query's own `filter` introduces is rejected as well.
SELECT * FROM eval('SELECT 1 AS good SETTINGS filter = ''"bad-col" = 1''') SETTINGS enforce_strict_identifier_format = 1; -- { serverError BAD_ARGUMENTS }
-- An alphanumeric identifier is still accepted with the check enabled.
SELECT * FROM eval('SELECT 1 AS good_name') SETTINGS enforce_strict_identifier_format = 1;

-- `sql_compatible_division_for_integers` applies to the generated query, same as when it is executed
-- directly: both when it is inherited from the outer query and when the generated query sets it itself.
SELECT * FROM eval('SELECT 5 / 2 AS q, toTypeName(q)') SETTINGS sql_compatible_division_for_integers = 1;
SELECT * FROM eval('SELECT 5 / 2 AS q, toTypeName(q)') SETTINGS sql_compatible_division_for_integers = 0;
SELECT * FROM eval('SELECT 5 / 2 AS q, toTypeName(q) SETTINGS sql_compatible_division_for_integers = 1') SETTINGS sql_compatible_division_for_integers = 0;
-- The automatic column name stays the same as without the setting.
SELECT `divide(5, 2)` FROM eval('SELECT 5 / 2') SETTINGS sql_compatible_division_for_integers = 1;
-- It also applies to an expression that only the generated query's own `filter` introduces.
SELECT * FROM eval('SELECT number FROM numbers(6) SETTINGS filter = ''number / 2 = 1''') ORDER BY number SETTINGS sql_compatible_division_for_integers = 1;
-- Division is resolved before the global `WITH` expansion, so every branch gets the division of the `WITH` scope.
SELECT sum(q) FROM eval('WITH 5 / 2 AS q SELECT q SETTINGS sql_compatible_division_for_integers = 1 UNION ALL SELECT q');
SELECT count() FROM eval('WITH 5 / 2 AS q SELECT q SETTINGS sql_compatible_division_for_integers = 1 INTERSECT ALL SELECT q');
SELECT count() FROM eval('WITH 5 / 2 AS q SELECT q SETTINGS sql_compatible_division_for_integers = 1 EXCEPT ALL SELECT q');
-- The settings of an enclosing `SETTINGS` clause are not used, so identical `eval` calls under different such
-- clauses agree, whichever of them is analyzed first.
SELECT a.q, b.q FROM (SELECT q FROM view(SELECT q FROM eval('SELECT 5 / 2 AS q')) SETTINGS sql_compatible_division_for_integers = 1) AS a CROSS JOIN (SELECT q FROM view(SELECT q FROM eval('SELECT 5 / 2 AS q')) SETTINGS sql_compatible_division_for_integers = 0) AS b;
SELECT a.q, b.q FROM (SELECT q FROM view(SELECT q FROM eval('SELECT 5 / 2 AS q')) SETTINGS sql_compatible_division_for_integers = 0) AS a CROSS JOIN (SELECT q FROM view(SELECT q FROM eval('SELECT 5 / 2 AS q')) SETTINGS sql_compatible_division_for_integers = 1) AS b;

-- The construction settings are materialized before the set operations are normalized, same as in a direct query.
SELECT count() FROM eval('SELECT number AS n FROM numbers(5) EXCEPT SELECT 1 AS n SETTINGS filter = ''n > 2''');
SELECT count() FROM eval('SELECT number FROM numbers(5) SETTINGS filter = ''number IN (SELECT 1 UNION ALL SELECT 2)''');

-- Query parameters inside the generated query are substituted, same as when it is executed directly:
-- both a parameter bound by the generated query's own SETTINGS and a parameter of the session.
SELECT * FROM eval('SELECT {x:UInt64} AS n SETTINGS param_x = ''3''');
SET param_y = '4';
SELECT * FROM eval('SELECT {y:UInt64} AS n');
SELECT * FROM eval('SELECT number FROM numbers(10) SETTINGS filter = ''number = {y:UInt64}''');
SELECT * FROM eval('SELECT {unknown_parameter:UInt64} AS n'); -- { serverError UNKNOWN_QUERY_PARAMETER }
-- Only the parameters bound for the whole query are substituted, so identical `eval` calls cannot mix up the
-- bindings that enclosing `SETTINGS` clauses add or change: such a placeholder is rejected, also when its type
-- is `Nullable`, which an unbound placeholder of the generated query alone would substitute with `NULL`.
SELECT n FROM (SELECT n FROM eval('SELECT {y:UInt64} AS n') SETTINGS param_other = '1');
SELECT n FROM (SELECT n FROM eval('SELECT {z:UInt64} AS n') SETTINGS param_z = '1'); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT n FROM (SELECT n FROM eval('SELECT {y:UInt64} AS n') SETTINGS param_y = '5'); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT n FROM (SELECT n FROM eval('SELECT {z:Nullable(UInt64)} AS n') SETTINGS param_z = '1'); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT n FROM (SELECT n FROM eval('SELECT {y:Nullable(UInt64)} AS n') SETTINGS param_y = '5'); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT n FROM eval('SELECT {z:Nullable(UInt64)} AS n');

-- The generated query's own SETTINGS are clamped to the settings constraints, same as the SETTINGS of a `view`
-- or a subquery, so under `readonly = 1` they are dropped instead of rejecting the query.
SELECT * FROM view(SELECT 1 AS x SETTINGS max_result_rows = 100) SETTINGS readonly = 1;
SELECT * FROM eval('SELECT 2 AS x SETTINGS max_result_rows = 100') SETTINGS readonly = 1;
-- The limits are read from the clamped settings, so a dropped inner `max_ast_elements` does not reject the query.
SELECT count() FROM eval('SELECT 1 + 2 + 3 + 4 + 5 SETTINGS max_ast_elements = 5') SETTINGS readonly = 1;
