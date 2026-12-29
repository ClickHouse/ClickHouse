-- Column, subcolumn and qualifier resolution for `enable_case_insensitive_syntax`.
-- Every identifier is lower-cased first, then matched against the real, stored names ignoring case.

-- A replica resolves the query text ignoring case too, so names that differ only in case collide there.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_ci;
DROP TABLE IF EXISTS t_ci_lower;
DROP TABLE IF EXISTS t_ci_ambig;
DROP TABLE IF EXISTS t_ci_left;
DROP TABLE IF EXISTS t_ci_right;
DROP TABLE IF EXISTS t_ci_u1;
DROP TABLE IF EXISTS t_ci_u2;
DROP TABLE IF EXISTS t_ci_u3;
DROP TABLE IF EXISTS t_ci_uf1;
DROP TABLE IF EXISTS t_ci_uf2;
DROP TABLE IF EXISTS t_ci_json;
DROP TABLE IF EXISTS MixedTab;
DROP TABLE IF EXISTS t_ci_seed;

CREATE TABLE t_ci
(
    Id UInt64,
    Ts DateTime,
    UserName String,
    j JSON,
    tup Tuple(Aa UInt8, aa UInt8),
    tup2 Tuple(Bb UInt8, bB UInt8),
    Point Tuple(X UInt8, Y UInt8),
    n Nested(Key String, Value UInt8),
    Doubled UInt64 ALIAS Id * 2
)
ENGINE = MergeTree ORDER BY Id;

INSERT INTO t_ci VALUES (1, '2020-01-01 00:00:00', 'alice', '{"Key" : "upper", "key" : "lower"}', (10, 20), (1, 2), (3, 4), ['a', 'b'], [5, 6]);

CREATE TABLE t_ci_lower (Id UInt64, id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_lower VALUES (1, 2);

CREATE TABLE t_ci_ambig (Val UInt64, VAL UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_ambig VALUES (1, 2);

CREATE TABLE t_ci_left (Id UInt64, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ci_right (ID UInt64, R String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_left VALUES (1, 'left');
INSERT INTO t_ci_right VALUES (1, 'right');

-- For `USING`, both sides have the same real column name `Key`, which differs only in case from the written key.
CREATE TABLE t_ci_u1 (Key UInt64, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ci_u2 (Key UInt64, R String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ci_u3 (Key UInt64, M String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_u1 VALUES (1, 'left');
INSERT INTO t_ci_u2 VALUES (1, 'right');
INSERT INTO t_ci_u3 VALUES (1, 'mid');

-- Non-matching rows on both sides, so FULL / RIGHT joins fill the merged key from whichever side has the row.
CREATE TABLE t_ci_uf1 (Key UInt64, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ci_uf2 (Key UInt64, R String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_uf1 VALUES (1, 'l1'), (2, 'l2');
INSERT INTO t_ci_uf2 VALUES (1, 'r1'), (3, 'r3');

CREATE TABLE t_ci_json (j JSON(Abc UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_json VALUES ('{"Abc" : 7}');

-- A real table whose name differs from the written qualifier only in case (table lookup is case-insensitive).
CREATE TABLE MixedTab (Id UInt64, Val String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO MixedTab VALUES (7, 'x');

CREATE TABLE t_ci_seed (Node UInt64) ENGINE = MergeTree ORDER BY Node;
INSERT INTO t_ci_seed VALUES (1);

SELECT '-- setting off';
SELECT id FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
SELECT t_ci.ID FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
SELECT point.x FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
SELECT Number FROM numbers(3); -- { serverError UNKNOWN_IDENTIFIER }

SET enable_case_insensitive_syntax = 1;

SELECT '-- plain column';
SELECT id, username FROM t_ci;
SELECT ID FROM t_ci WHERE USERNAME = 'alice' ORDER BY iD;
SELECT missing FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- qualified column';
SELECT t_ci.id FROM t_ci;
SELECT T_CI.id FROM t_ci;
SELECT a.id, A.username FROM t_ci AS a;
SELECT T_ci.missing FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
-- An alias that differs from the table name only in case is the same qualifier (both lower-cased).
SELECT T_CI.id FROM t_ci AS T_ci;
SELECT {CLICKHOUSE_DATABASE:Identifier}.T_CI.id FROM t_ci;

SELECT '-- header names are lower-cased';
SELECT id, USERNAME, ts FROM t_ci FORMAT TSVWithNames;
SELECT id AS x, username FROM t_ci FORMAT TSVWithNames;
SELECT point.x, POINT.Y FROM t_ci FORMAT TSVWithNames;

SELECT '-- ambiguity: a lower-case column does not win over one that differs only in case';
SELECT id FROM t_ci_lower; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT ID FROM t_ci_lower; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT Id FROM t_ci_lower; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- ambiguity: two columns differ only in case';
SELECT VAL FROM t_ci_ambig; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT val FROM t_ci_ambig; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a.VAL FROM t_ci_ambig AS a; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- expression alias in another case';
SELECT ID + 1 AS next, next + 1 AS a, NEXT + 2 AS b FROM t_ci;
WITH 5 AS five SELECT five + Id AS c FROM t_ci;

SELECT '-- JSON path is read as written';
SELECT j.Key, j.key, j.KEY FROM t_ci;
-- A typed path too: `j.Abc` is the typed element, `j.abc` is another (absent) path.
SELECT j.Abc, j.abc, toTypeName(j.Abc) FROM t_ci_json;
SELECT J.Abc, getSubcolumn(j, 'Abc') FROM t_ci_json FORMAT TSVWithNames;

SELECT '-- tuple elements';
SELECT tup.Aa, tup.aa FROM t_ci; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT point.x, a.point.y FROM t_ci AS a;
SELECT p.x FROM (SELECT Point AS P FROM t_ci);
SELECT s.point.x FROM (SELECT Point FROM t_ci) AS s;
SELECT tup2.Bb FROM t_ci; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- Nested';
SELECT N.key, n.VALUE FROM t_ci FORMAT TSVWithNames;

SELECT '-- ALIAS column';
SELECT doubled, DOUBLED + 1 AS d FROM t_ci FORMAT TSVWithNames;

SELECT '-- JOIN ON';
-- `Id` and `ID` of two joined tables are one name, as `id` and `id` are.
SELECT id FROM t_ci_left AS l JOIN t_ci_right AS r ON l.Id = r.ID;
SELECT id FROM t_ci_left AS l JOIN t_ci_right AS r ON l.Id + 1 = r.ID + 1 SETTINGS single_join_prefer_left_table = 0; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT l.id, r.id, L.l, R.r FROM t_ci_left AS l JOIN t_ci_right AS r ON l.id = r.id;
SELECT t_ci_left.ID, T_CI_RIGHT.Id FROM t_ci_left JOIN t_ci_right ON T_ci_left.id = t_ci_right.id FORMAT TSVWithNames;

SELECT '-- JOIN USING (both sides have the real column Key)';
SELECT L, R FROM t_ci_u1 JOIN t_ci_u2 USING (KEY) ORDER BY L;
SELECT KEY, L, R FROM t_ci_u1 JOIN t_ci_u2 USING (KEY) ORDER BY L FORMAT TSVWithNames;
SELECT * FROM t_ci_u1 JOIN t_ci_u2 USING (key) ORDER BY L FORMAT TSVWithNames;
SELECT L, R FROM t_ci_u1 LEFT JOIN t_ci_u2 USING (ID); -- { serverError UNKNOWN_IDENTIFIER }
SELECT L, R FROM t_ci_u1 JOIN t_ci_u2 USING (Missing); -- { serverError UNKNOWN_IDENTIFIER }
-- The merged key stays usable as a left-side key of the next join, and across FULL / RIGHT joins.
SELECT KEY, L, M, R FROM t_ci_u1 JOIN t_ci_u3 USING (key) JOIN t_ci_u2 USING (KEY) ORDER BY L FORMAT TSVWithNames;
-- FULL / RIGHT joins over non-matching rows: the merged key is default-filled from the side that has the row.
SELECT KEY, L, R FROM t_ci_uf1 FULL JOIN t_ci_uf2 USING (Key) ORDER BY KEY FORMAT TSVWithNames;
SELECT KEY, L, R FROM t_ci_uf1 RIGHT JOIN t_ci_uf2 USING (kEy) ORDER BY KEY FORMAT TSVWithNames;

SELECT '-- JOIN USING where the real key names differ in case between the sides';
SELECT * FROM t_ci_left JOIN t_ci_right USING (id) FORMAT TSVWithNames;
SELECT ID, L, R FROM t_ci_left JOIN t_ci_right USING (ID) FORMAT TSVWithNames;

SELECT '-- qualifier binds to a real table name differing only in case';
SELECT MIXEDtab.id FROM mixedtab;
SELECT MIXEDTAB.* FROM MixedTab FORMAT TSVWithNames;
SELECT {CLICKHOUSE_DATABASE:Identifier}.MIXEDTAB.VAL FROM MixedTab;

SELECT '-- recursive CTE USING KEY';
SET enable_keyed_recursive_cte = 1;
WITH RECURSIVE cte USING KEY (NODE) AS (SELECT * FROM t_ci_seed UNION ALL SELECT Node + 1 FROM cte WHERE Node < 3) SELECT node FROM cte ORDER BY NODE;
SET enable_keyed_recursive_cte = 0;

SELECT '-- subqueries and CTE';
SELECT VAL FROM (SELECT Id AS Val FROM t_ci);
SELECT S.val FROM (SELECT Id AS Val FROM t_ci) AS s;
WITH cte AS (SELECT Id AS Val FROM t_ci) SELECT CTE.val FROM cte;
SELECT (SELECT count() FROM t_ci_right WHERE id = l.ID) AS c FROM t_ci_left AS l;
SELECT L FROM t_ci_left AS l WHERE EXISTS (SELECT 1 FROM t_ci_right AS r WHERE r.id = L.id);

SELECT '-- table function columns';
SELECT Number FROM numbers(3) ORDER BY NUMBER;

SELECT '-- EXCEPT / REPLACE / COLUMNS';
SELECT * EXCEPT (ID) FROM t_ci_left ORDER BY Id;
SELECT * EXCEPT ('^id$') FROM t_ci_left ORDER BY Id;
SELECT * REPLACE (Id + 100 AS ID) FROM t_ci_left ORDER BY L FORMAT TSVWithNames;
SELECT COLUMNS(ID, l) FROM t_ci_left ORDER BY Id;
SELECT t.COLUMNS(ID, l) FROM t_ci_left AS t ORDER BY Id;
-- A regular expression is matched as written (case-sensitive): `^Id$` matches, `^id$` matches nothing.
SELECT COLUMNS('^Id$') FROM t_ci_left ORDER BY Id;
SELECT COLUMNS('^id$') FROM t_ci_left ORDER BY Id; -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }
SELECT COLUMNS(Missing) FROM t_ci_left; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- INTERPOLATE';
SELECT number AS n, number * 10 AS Val FROM numbers(3) WHERE number != 1 ORDER BY n WITH FILL INTERPOLATE (VAL AS VAL + 1);

SELECT '-- quoted identifiers are lower-cased too';
SELECT `Id` FROM t_ci;

SELECT '-- GROUP BY / HAVING / ORDER BY / PREWHERE';
SELECT username, count() FROM t_ci GROUP BY USERNAME HAVING max(ID) > 0 ORDER BY UserNAME;
SELECT id FROM t_ci PREWHERE ID = 1 WHERE username != '';

DROP TABLE t_ci;
DROP TABLE t_ci_lower;
DROP TABLE t_ci_ambig;
DROP TABLE t_ci_left;
DROP TABLE t_ci_right;
DROP TABLE t_ci_u1;
DROP TABLE t_ci_u2;
DROP TABLE t_ci_u3;
DROP TABLE t_ci_uf1;
DROP TABLE t_ci_uf2;
DROP TABLE t_ci_json;
DROP TABLE MixedTab;
DROP TABLE t_ci_seed;
