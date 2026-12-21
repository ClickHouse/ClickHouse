-- Compound names under a `Nested` prefix in `ARRAY JOIN`: https://github.com/ClickHouse/ClickHouse/issues/142079
SET analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 1;

SELECT `n.a.b` FROM (SELECT [1] AS `n.a.b`) ARRAY JOIN n;
SELECT n.a.b FROM (SELECT [1] AS `n.a.b`) ARRAY JOIN n;
SELECT `n.a.b` FROM (SELECT [111] AS `n.a.b`, [tuple(222)::Tuple(b UInt16)] AS `n.a`) ARRAY JOIN n;
SELECT `n.a.b` FROM (SELECT [tuple(222)::Tuple(b UInt16)] AS `n.a`, [111] AS `n.a.b`) ARRAY JOIN n;
SELECT `n.a.b`, n.a.b FROM (SELECT [111] AS `n.a.b`, [tuple(222)::Tuple(b UInt16)] AS `n.a`, 1 AS id) AS t1 ARRAY JOIN n JOIN (SELECT 1 AS id) AS t2 ON t1.id = t2.id;

DROP TABLE IF EXISTS tab_nested_compound;
CREATE TABLE tab_nested_compound (`x.a` Array(String), `x.b.first` Array(UInt32), `x.b.second` Array(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab_nested_compound VALUES (['a1', 'a2'], [1, 2], ['s1', 's2']);
SELECT x.a, x.b.first, x.b.second FROM tab_nested_compound ARRAY JOIN x ORDER BY ALL;
SELECT x.b.first FROM tab_nested_compound LEFT ARRAY JOIN x ORDER BY ALL;
DROP TABLE tab_nested_compound;
