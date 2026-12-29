-- With `enable_case_insensitive_syntax` a name in `COLUMNS`, `EXCEPT` and `REPLACE` matches a column ignoring case.
-- Tables with the suffix `_lower` are the lower-case twins: the same query over them returns the same rows.

SET enable_case_insensitive_syntax = 1;

CREATE TABLE m (Id UInt32, V UInt32) ENGINE = Memory;
CREATE TABLE m_lower (id UInt32, v UInt32) ENGINE = Memory;
CREATE TABLE l2 (id UInt32, z UInt32) ENGINE = Memory;
CREATE TABLE m2 (Id UInt32, Z UInt32) ENGINE = Memory;
CREATE TABLE m2_lower (id UInt32, z UInt32) ENGINE = Memory;
CREATE TABLE both (Id UInt32, id UInt32, w UInt32) ENGINE = Memory;
INSERT INTO m VALUES (1, 10);
INSERT INTO m_lower VALUES (1, 10);
INSERT INTO l2 VALUES (1, 20);
INSERT INTO m2 VALUES (2, 20);
INSERT INTO m2_lower VALUES (2, 20);
INSERT INTO both VALUES (1, 2, 3);

SELECT '-- REPLACE changes the other clauses: WHERE';
SELECT count() FROM (SELECT * REPLACE (0 AS Id) FROM m WHERE Id = 1);
SELECT count() FROM (SELECT * REPLACE (0 AS id) FROM m_lower WHERE id = 1);

SELECT '-- the projection';
SELECT * REPLACE (7 AS Id), Id + 1 FROM m;
SELECT * REPLACE (7 AS id), id + 1 FROM m_lower;

CREATE TABLE g (Id Int32) ENGINE = Memory;
CREATE TABLE g_lower (id Int32) ENGINE = Memory;
INSERT INTO g VALUES (1), (2), (11);
INSERT INTO g_lower VALUES (1), (2), (11);

SELECT '-- GROUP BY';
SELECT * REPLACE (intDiv(Id, 10) AS Id), count() FROM g GROUP BY Id ORDER BY ALL;
SELECT * REPLACE (intDiv(id, 10) AS id), count() FROM g_lower GROUP BY id ORDER BY ALL;

SELECT '-- HAVING';
SELECT * REPLACE (intDiv(Id, 10) AS Id), count() FROM g GROUP BY Id HAVING Id = 1;
SELECT * REPLACE (intDiv(id, 10) AS id), count() FROM g_lower GROUP BY id HAVING id = 1;

SELECT '-- ORDER BY';
SELECT * REPLACE (-Id AS Id) FROM g ORDER BY Id;
SELECT * REPLACE (-id AS id) FROM g_lower ORDER BY id;

SELECT '-- WHERE over JOIN USING';
SELECT * REPLACE (5 AS Id) FROM m FULL JOIN m2 USING (Id) WHERE Id = 5 ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT * REPLACE (5 AS id) FROM m_lower FULL JOIN m2_lower USING (id) WHERE id = 5 ORDER BY ALL SETTINGS join_use_nulls = 1;

CREATE TABLE aj1 (Arr Array(UInt8), K UInt8) ENGINE = Memory;
CREATE TABLE aj1_lower (arr Array(UInt8), k UInt8) ENGINE = Memory;
CREATE TABLE aj_both (Arr Array(UInt8), arr Array(UInt8), K UInt8) ENGINE = Memory;
INSERT INTO aj1 VALUES ([1, 2], 5);
INSERT INTO aj1_lower VALUES ([1, 2], 5);

SELECT '-- WHERE over ARRAY JOIN';
SELECT * REPLACE (Arr + 1 AS ARR) FROM aj1 ARRAY JOIN Arr WHERE arr = 3;
SELECT * REPLACE (arr + 1 AS arr) FROM aj1_lower ARRAY JOIN arr WHERE arr = 3;

SELECT '-- the same name in different tables is not ambiguous';
SELECT * EXCEPT (id) FROM m CROSS JOIN l2;
SELECT * EXCEPT (id) FROM m_lower CROSS JOIN l2;
SELECT * REPLACE (0 AS id) FROM m CROSS JOIN l2;
SELECT * REPLACE (0 AS id) FROM m_lower CROSS JOIN l2;

SELECT '-- the same, for a list of qualified names in COLUMNS and for STRICT';
SELECT COLUMNS(m.id, l2.id, z) EXCEPT (id) FROM m CROSS JOIN l2;
SELECT COLUMNS(m_lower.id, l2.id, z) EXCEPT (id) FROM m_lower CROSS JOIN l2;
SELECT COLUMNS(m.id, l2.id, z) REPLACE (0 AS id) FROM m CROSS JOIN l2;
SELECT COLUMNS(m_lower.id, l2.id, z) REPLACE (0 AS id) FROM m_lower CROSS JOIN l2;
SELECT * EXCEPT STRICT (id) FROM m CROSS JOIN l2;
SELECT * EXCEPT STRICT (id) FROM m_lower CROSS JOIN l2;

CREATE TABLE tup (t Tuple(X UInt8, Y UInt8)) ENGINE = Memory;
CREATE TABLE tup_lower (t Tuple(x UInt8, y UInt8)) ENGINE = Memory;
CREATE TABLE tup_both (t Tuple(X UInt8, x UInt8, Y UInt8)) ENGINE = Memory;
INSERT INTO tup VALUES ((1, 2));
INSERT INTO tup_lower VALUES ((1, 2));
INSERT INTO tup_both VALUES ((1, 2, 3));

SELECT '-- elements of a Tuple';
SELECT t.COLUMNS(X) FROM tup;
SELECT t.COLUMNS(x) FROM tup_lower;
SELECT t.* EXCEPT (X) FROM tup;
SELECT t.* EXCEPT (x) FROM tup_lower;
SELECT t.* REPLACE (9 AS X) FROM tup;
SELECT t.* REPLACE (9 AS x) FROM tup_lower;
SELECT t.COLUMNS(x) FROM tup_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t.* EXCEPT (x) FROM tup_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t.* REPLACE (9 AS x) FROM tup_both; -- { serverError AMBIGUOUS_IDENTIFIER }

-- The dictionary of the `ALIAS` expressions is dropped, so the analysis of these columns fails.
CREATE DICTIONARY dict (k UInt64, x UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE al (a UInt64, Bad UInt64 ALIAS dictGet('dict', 'x', a)) ENGINE = Memory;
CREATE TABLE al_lower (a UInt64, bad UInt64 ALIAS dictGet('dict', 'x', a)) ENGINE = Memory;
INSERT INTO al VALUES (1);
INSERT INTO al_lower VALUES (1);
DROP DICTIONARY dict SETTINGS check_table_dependencies = 0;

SELECT '-- a discarded ALIAS column is not analyzed';
SET asterisk_include_alias_columns = 1;
SELECT * EXCEPT (Bad) FROM al;
SELECT * EXCEPT (bad) FROM al_lower;
SELECT * REPLACE (4 AS Bad) FROM al;
SELECT * REPLACE (4 AS bad) FROM al_lower;
SELECT * FROM al; -- { serverError BAD_ARGUMENTS }
SET asterisk_include_alias_columns = 0;

SELECT '-- a regexp matches the real name, and the result has the real name';
SELECT * EXCEPT ('^Id$') FROM m;
SELECT * EXCEPT ('^id$') FROM m;
SELECT * REPLACE (0 AS ID) FROM m FORMAT TSVWithNames;

SELECT '-- STRICT';
SELECT * EXCEPT STRICT (Id) FROM m;
SELECT * REPLACE STRICT (0 AS Id) FROM m;
SELECT * EXCEPT STRICT (Missing) FROM m; -- { serverError BAD_ARGUMENTS }
SELECT * REPLACE STRICT (0 AS Missing) FROM m; -- { serverError BAD_ARGUMENTS }

SELECT '-- names of one table that differ only in case are ambiguous';
SELECT * EXCEPT (id) FROM both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * REPLACE (0 AS id) FROM both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * EXCEPT (arr) FROM aj_both ARRAY JOIN Arr AS q; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * EXCEPT (w) FROM both;

SELECT '-- the side that a SEMI or ANTI join hides cannot make a name ambiguous';
SELECT * EXCEPT (id) FROM m LEFT SEMI JOIN both ON m.V = both.w + 7 SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT * REPLACE (0 AS id) FROM m LEFT SEMI JOIN both ON m.V = both.w + 7 SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT * EXCEPT (id) FROM both RIGHT SEMI JOIN m ON m.V = both.w + 7 SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT * EXCEPT (id) FROM m LEFT ANTI JOIN both ON m.V = both.w SETTINGS anti_join_include_columns_from_both_sides = 0;
SELECT * EXCEPT (id) FROM m LEFT SEMI JOIN both ON m.V = both.w + 7 INNER JOIN m2 ON m2.Z = m.V + 10 SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT * EXCEPT (id) FROM both LEFT SEMI JOIN m ON m.V = both.w + 7 SETTINGS semi_join_include_columns_from_both_sides = 0; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * EXCEPT (id) FROM m LEFT SEMI JOIN both ON m.V = both.w + 7 SETTINGS semi_join_include_columns_from_both_sides = 1; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a constant GROUP BY key is not Nullable in the argument of an aggregate function in APPLY';
WITH (1, 2) AS k SELECT k.* APPLY anyLast FROM numbers(0) GROUP BY GROUPING SETS ((number, k.1), ()) SETTINGS group_by_use_nulls = 1;
WITH (1, 2) AS k SELECT k.* APPLY (x -> toTypeName(anyLast(x))) FROM numbers(0) GROUP BY GROUPING SETS ((number, k.1), ()) SETTINGS group_by_use_nulls = 1;

DROP TABLE m, m_lower, l2, m2, m2_lower, both, g, g_lower, aj1, aj1_lower, aj_both, tup, tup_lower, tup_both, al, al_lower;
