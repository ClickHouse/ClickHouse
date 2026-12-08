DROP TABLE IF EXISTS t_ci;
DROP TABLE IF EXISTS t_ci_siblings;
DROP TABLE IF EXISTS t_ci_left;
DROP TABLE IF EXISTS t_ci_right;

CREATE TABLE t_ci
(
    Id UInt64,
    Ts DateTime,
    UserName String,
    j JSON,
    tup Tuple(Aa UInt8, aa UInt8),
    Point Tuple(X UInt8, Y UInt8),
    n Nested(Key String, Value UInt8),
    Doubled UInt64 ALIAS Id * 2
)
ENGINE = MergeTree ORDER BY Id;

INSERT INTO t_ci VALUES (1, '2020-01-01 00:00:00', 'alice', '{"Key" : "upper", "key" : "lower"}', (10, 20), (3, 4), ['a', 'b'], [5, 6]);

CREATE TABLE t_ci_siblings (Id UInt64, id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_siblings VALUES (1, 2);

CREATE TABLE t_ci_left (Id UInt64, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ci_right (ID UInt64, R String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_left VALUES (1, 'left');
INSERT INTO t_ci_right VALUES (1, 'right');

SELECT '-- setting is off';
SELECT id FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
SELECT t_ci.ID FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
SELECT arrayMap(X -> x + 1, [1, 2]); -- { serverError UNKNOWN_IDENTIFIER }

SET enable_case_insensitive_columns = 1;

SELECT '-- plain column';
SELECT id, username FROM t_ci;
SELECT ID FROM t_ci WHERE USERNAME = 'alice' ORDER BY iD;
SELECT missing FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- qualified column';
SELECT t_ci.id FROM t_ci;
SELECT T_CI.id FROM t_ci;
SELECT a.id, A.username FROM t_ci AS a;
SELECT T_ci.missing FROM t_ci; -- { serverError UNKNOWN_IDENTIFIER }
-- An alias that differs from the table name only in case is the same qualifier.
SELECT T_CI.id FROM t_ci AS T_ci;
SELECT {CLICKHOUSE_DATABASE:Identifier}.T_CI.id FROM t_ci;

SELECT '-- header names';
SELECT id, USERNAME, T_CI.ts FROM t_ci FORMAT TSVWithNames;
SELECT id AS x, username FROM t_ci FORMAT TSVWithNames;

SELECT '-- case siblings';
SELECT Id, id FROM t_ci_siblings;
SELECT ID FROM t_ci_siblings; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT s.iD FROM t_ci_siblings AS s; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- alias with the name of a column in another case';
SELECT ID + 1 AS id FROM t_ci;
SELECT toDate(Ts) AS ts FROM t_ci WHERE Ts >= '2020-01-01 00:00:00';
SELECT toDate(Ts) AS ts FROM t_ci WHERE ts >= '2020-01-01';
SELECT toDate(Ts) AS ts FROM t_ci WHERE TS >= '2020-01-01'; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- expression alias';
SELECT Id + 1 AS Next, next + 1 AS a, NEXT + 2 AS b FROM t_ci;
WITH 5 AS Five SELECT five + Id AS c FROM t_ci;

SELECT '-- JSON path keeps its case';
SELECT j.Key, j.key FROM t_ci;
SELECT J.Key, J.key FROM t_ci;
SELECT T_CI.J.Key, t_ci.J.key FROM t_ci;
SELECT J.KEY FROM t_ci;

SELECT '-- tuple elements';
SELECT tup.Aa, tup.aa FROM t_ci;
SELECT TUP.AA FROM t_ci; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT tup.AA FROM t_ci; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT point.x, POINT.Y FROM t_ci FORMAT TSVWithNames;
SELECT a.point.y FROM t_ci AS a;
SELECT p.x FROM (SELECT Point AS P FROM t_ci);
SELECT s.point.x FROM (SELECT Point FROM t_ci) AS s;

SELECT '-- Nested';
SELECT N.key, n.VALUE FROM t_ci FORMAT TSVWithNames;

SELECT '-- ALIAS column';
SELECT doubled, DOUBLED + 1 AS d FROM t_ci FORMAT TSVWithNames;

SELECT '-- JOIN';
SELECT id FROM t_ci_left AS l JOIN t_ci_right AS r ON l.Id = r.ID; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT l.id, r.id, L.l, R.r FROM t_ci_left AS l JOIN t_ci_right AS r ON l.id = r.id;
SELECT t_ci_left.ID, T_CI_RIGHT.Id FROM t_ci_left JOIN t_ci_right ON T_ci_left.id = t_ci_right.id FORMAT TSVWithNames;

SELECT '-- subqueries';
SELECT VAL FROM (SELECT Id AS Val FROM t_ci);
SELECT S.val FROM (SELECT Id AS Val FROM t_ci) AS s;
WITH cte AS (SELECT Id AS Val FROM t_ci) SELECT CTE.val FROM cte;
SELECT (SELECT count() FROM t_ci_right WHERE id = l.ID) AS c FROM t_ci_left AS l;
SELECT L FROM t_ci_left AS l WHERE EXISTS (SELECT 1 FROM t_ci_right AS r WHERE r.id = L.id);

SELECT '-- lambda argument';
SELECT arrayMap(X -> x + 1, [1, 2]);
SELECT arrayMap(x -> X + ID, [1, 2]) FROM t_ci;
SELECT arrayMap((X, x) -> x, [1], [2]);
SELECT arrayMap((Xa, xa) -> XA, [1], [2]); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- other clauses';
SELECT username, count() FROM t_ci GROUP BY USERNAME HAVING max(ID) > 0 ORDER BY UserNAME;
SELECT id FROM t_ci PREWHERE ID = 1 WHERE username != '';

DROP TABLE t_ci;
DROP TABLE t_ci_siblings;
DROP TABLE t_ci_left;
DROP TABLE t_ci_right;
