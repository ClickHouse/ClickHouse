-- `ASTSelectIntersectExceptQuery::formatImpl` parenthesizes every compound operand, with one
-- exception: an `INTERSECT` standing as the last operand of an `EXCEPT` and carrying the trailing
-- `SETTINGS` clause of the whole query. `INTERSECT` binds tighter than `EXCEPT`
-- (docs/reference/statements/select/intersect.mdx:12 "The `INTERSECT` operator has a higher priority
-- than the `UNION` and `EXCEPT` clauses", docs/reference/statements/select/except.mdx:16), so the
-- parentheses are not needed to keep the precedence - and they would re-scope the trailing
-- `SETTINGS` clause to the `INTERSECT` alone, which changes the result of the query.
--
-- The stored SQL of a view is the normalized AST printed by `formatImpl`, so
-- `extract(formatQuerySingleLine(create_table_query), 'AS .*')` pins the exact printed form
-- independently of the database name and the table UUID, and the `DETACH`/`ATTACH` roundtrip proves
-- that the printed form reparses to the same query.

-- The session baseline that the trailing `SETTINGS` clause has to override. `c0` reads the value back,
-- so `c0 = 1` holds only while that clause applies to the whole query and not to one operand of it.
SET transform_null_in = 0;

-- Case 1: `{1} EXCEPT DISTINCT ({2} INTERSECT DISTINCT {3})` = `{1} EXCEPT DISTINCT {}` = `{1}`.
-- The `INTERSECT` operand carries the trailing `SETTINGS` clause and is printed without parentheses.
DROP TABLE IF EXISTS v_except_intersect_settings;

CREATE VIEW v_except_intersect_settings AS
SELECT toUInt8(getSetting('transform_null_in')) AS c0
EXCEPT DISTINCT SELECT 2
INTERSECT DISTINCT SELECT 3
SETTINGS transform_null_in = 1;

SELECT extract(formatQuerySingleLine(create_table_query), 'AS .*') FROM system.tables
WHERE database = currentDatabase() AND name = 'v_except_intersect_settings';
SELECT * FROM v_except_intersect_settings ORDER BY ALL;
SELECT '---';

DETACH TABLE v_except_intersect_settings SYNC;
ATTACH TABLE v_except_intersect_settings;

SELECT * FROM v_except_intersect_settings ORDER BY ALL;

DROP TABLE v_except_intersect_settings;
SELECT '===';

-- Case 2: the same query with the parentheses written out. They scope the `SETTINGS` clause to the
-- `INTERSECT`, so `c0` falls back to the session value and the row is `0` instead of `1`. This is the
-- form that case 1 must not be printed as.
DROP TABLE IF EXISTS v_paren_intersect_settings;

CREATE VIEW v_paren_intersect_settings AS
SELECT toUInt8(getSetting('transform_null_in')) AS c0
EXCEPT DISTINCT (SELECT 2 INTERSECT DISTINCT SELECT 3 SETTINGS transform_null_in = 1);

SELECT extract(formatQuerySingleLine(create_table_query), 'AS .*') FROM system.tables
WHERE database = currentDatabase() AND name = 'v_paren_intersect_settings';
SELECT * FROM v_paren_intersect_settings ORDER BY ALL;

DROP TABLE v_paren_intersect_settings;
SELECT '===';

-- Case 3: a nested set operation that is not the last operand keeps its parentheses, whatever the
-- trailing `SETTINGS` clause is. `{1} INTERSECT ALL {1} INTERSECT ALL {1}` folds left to right, so the
-- first operand of the outer `INTERSECT ALL` is itself an `INTERSECT ALL` node.
DROP TABLE IF EXISTS v_intersect_chain_settings;

CREATE VIEW v_intersect_chain_settings AS
SELECT toUInt8(getSetting('transform_null_in')) AS c0
INTERSECT ALL SELECT 1
INTERSECT ALL SELECT 1
SETTINGS transform_null_in = 1;

SELECT extract(formatQuerySingleLine(create_table_query), 'AS .*') FROM system.tables
WHERE database = currentDatabase() AND name = 'v_intersect_chain_settings';
SELECT * FROM v_intersect_chain_settings ORDER BY ALL;
SELECT '---';

DETACH TABLE v_intersect_chain_settings SYNC;
ATTACH TABLE v_intersect_chain_settings;

SELECT * FROM v_intersect_chain_settings ORDER BY ALL;

DROP TABLE v_intersect_chain_settings;
SELECT '===';

-- Cases 4 and 5: a set operation standing as the last operand without carrying a trailing `SETTINGS`
-- clause. `SelectIntersectExceptQueryVisitor` never builds these two shapes - its right operand always
-- comes from the flat list of selects, and the one place that moves a set operation into the last slot
-- builds an `INTERSECT` under an `EXCEPT` - so they are reached through the JSON AST dialect, whose
-- reader accepts a nested `SelectIntersectExceptQuery` child. Both must keep the parentheses.
SET enable_json_ast_dialect = 1;

-- Case 4: `{1} INTERSECT ALL ({2} EXCEPT ALL {1})`, an `EXCEPT` as the last operand of an `INTERSECT`.
WITH
    (SELECT parseQueryToJSON($$SELECT 1$$)) AS j1,
    (SELECT parseQueryToJSON($$SELECT 2$$)) AS j2,
    (SELECT '{"type":"SelectIntersectExceptQuery","final_operator":"EXCEPT ALL","children":['
        || j2 || ',' || j1 || ']}') AS nested_except
SELECT formatQueryFromJSON('{"type":"SelectIntersectExceptQuery","final_operator":"INTERSECT ALL","children":['
    || j1 || ',' || nested_except || ']}');

-- Case 5: `{1} EXCEPT ALL ({2} EXCEPT ALL {1})`, an `EXCEPT` as the last operand of an `EXCEPT`.
WITH
    (SELECT parseQueryToJSON($$SELECT 1$$)) AS j1,
    (SELECT parseQueryToJSON($$SELECT 2$$)) AS j2,
    (SELECT '{"type":"SelectIntersectExceptQuery","final_operator":"EXCEPT ALL","children":['
        || j2 || ',' || j1 || ']}') AS nested_except
SELECT formatQueryFromJSON('{"type":"SelectIntersectExceptQuery","final_operator":"EXCEPT ALL","children":['
    || j1 || ',' || nested_except || ']}');

-- The parentheses of case 5 carry the meaning: `{1} EXCEPT ALL ({2} EXCEPT ALL {1})` is
-- `{1} EXCEPT ALL {2}` = `{1}`, one row, while the same operands without them are executed from left
-- to right (docs/reference/statements/select/except.mdx:15) as `({1} EXCEPT ALL {2}) EXCEPT ALL {1}`
-- = `{}`, no rows.
SELECT count() FROM ((SELECT 1) EXCEPT ALL ((SELECT 2) EXCEPT ALL (SELECT 1)));
SELECT count() FROM (SELECT 1 EXCEPT ALL SELECT 2 EXCEPT ALL SELECT 1);
