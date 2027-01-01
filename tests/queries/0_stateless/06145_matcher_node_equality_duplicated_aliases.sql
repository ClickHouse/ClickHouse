-- MatcherNode::isEqualImpl (src/Analyzer/MatcherNode.cpp) decides whether two unresolved
-- matcher nodes are the same expression. JOIN USING identifier resolution asks for exactly
-- that comparison: "Do not pick an arbitrary expression among duplicated aliases, unless all
-- of them are the same expression" (src/Analyzer/Resolve/QueryAnalyzer.cpp:7414).
--
-- Expected behaviour source: the description of analyzer_compatibility_join_using_top_level_identifier
-- in src/Core/Settings.cpp -- with the setting enabled the USING identifier is resolved from an
-- alias of the query, "in the WITH clause" included. When two WITH entries share one alias name,
-- the alias may be used only if the duplicated expressions compare equal; otherwise resolution
-- falls back to the column of the left table.
--
-- Below the shared alias b evaluates to 0 on both sides of every statement, while the left table
-- column b is 7 and the right table has b = 0. So the join matches (count 1) when the alias is
-- used and does not match (count 0) when resolution falls back to the left table column. Both
-- duplicates evaluate to 0 also in the statements whose matchers differ, so reporting those
-- matchers as equal would pick an alias worth 0 and would show up as count 1 as well. The last
-- statement is a control: with the setting disabled the alias is never consulted at all.

SELECT '-- matchers compare equal: USING resolves from the alias';

-- COLUMNS('x') twice: equal pattern
WITH (SELECT COLUMNS('x') FROM (SELECT 0 AS x)) AS b, (SELECT COLUMNS('x') FROM (SELECT 0 AS x)) AS b
SELECT 'equal_regexp', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

-- t.* twice: equal qualified asterisk, neither side carries a pattern
WITH (SELECT t.* FROM (SELECT 0 AS x) t) AS b, (SELECT t.* FROM (SELECT 0 AS x) t) AS b
SELECT 'equal_qualified_asterisk', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

SELECT '-- matchers differ: USING falls back to the left table column';

-- asterisk vs COLUMNS pattern: the matcher kind differs
WITH (SELECT * FROM (SELECT 0 AS x)) AS b, (SELECT COLUMNS('x') FROM (SELECT 0 AS x)) AS b
SELECT 'matcher_type', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

-- * vs t.*: same matcher kind, the qualifier differs
WITH (SELECT * FROM (SELECT 0 AS x) t) AS b, (SELECT t.* FROM (SELECT 0 AS x) t) AS b
SELECT 'qualified_identifier', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

-- COLUMNS(x) vs COLUMNS(y): column list form, the listed identifiers differ
WITH (SELECT COLUMNS(x) FROM (SELECT 0 AS x, 0 AS y)) AS b, (SELECT COLUMNS(y) FROM (SELECT 0 AS x, 0 AS y)) AS b
SELECT 'columns_identifiers', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

-- COLUMNS('x') vs COLUMNS('y'): everything equal but the pattern itself
WITH (SELECT COLUMNS('x') FROM (SELECT 0 AS x, 0 AS y)) AS b, (SELECT COLUMNS('y') FROM (SELECT 0 AS x, 0 AS y)) AS b
SELECT 'regexp_pattern', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;

SELECT '-- control: with the setting disabled the alias is not consulted at all';

WITH (SELECT COLUMNS('x') FROM (SELECT 0 AS x)) AS b, (SELECT COLUMNS('x') FROM (SELECT 0 AS x)) AS b
SELECT 'equal_regexp_setting_off', count() FROM (SELECT 7 AS b) t1 JOIN (SELECT 0 AS b) t2 USING (b)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 0;
