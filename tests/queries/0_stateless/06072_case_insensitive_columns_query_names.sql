-- Names that are not expression identifiers: `USING`, matcher transformers, `COLUMNS` lists, `INTERPOLATE`,
-- named windows, CTE names, table aliases, ARRAY JOIN aliases.

DROP TABLE IF EXISTS t_ciq_left;
DROP TABLE IF EXISTS t_ciq_right;
DROP TABLE IF EXISTS t_ciq_third;
DROP TABLE IF EXISTS t_ciq_siblings;

CREATE TABLE t_ciq_left (Id UInt64, L String, Arr Array(UInt8)) ENGINE = MergeTree ORDER BY Id;
CREATE TABLE t_ciq_right (id UInt64, R String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_ciq_third (iD UInt64, T String) ENGINE = MergeTree ORDER BY iD;
CREATE TABLE t_ciq_siblings (Id UInt64, id UInt64, S String) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_ciq_left VALUES (1, 'l1', [1, 2]), (2, 'l2', [3]);
INSERT INTO t_ciq_right VALUES (1, 'r1'), (3, 'r3');
INSERT INTO t_ciq_third VALUES (1, 't1'), (4, 't4');
INSERT INTO t_ciq_siblings VALUES (1, 2, 's');

SELECT '-- setting off';
SELECT L, R FROM t_ciq_left JOIN t_ciq_right USING (ID); -- { serverError UNKNOWN_IDENTIFIER }
SELECT COLUMNS(ID, l) FROM t_ciq_left; -- { serverError UNKNOWN_IDENTIFIER }
SELECT * EXCEPT (ID) FROM t_ciq_left ORDER BY Id;
SELECT * EXCEPT STRICT (ID) FROM t_ciq_left; -- { serverError BAD_ARGUMENTS }
SELECT * REPLACE STRICT (Id + 100 AS ID) FROM t_ciq_left; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER W FROM t_ciq_left WINDOW w AS (ORDER BY Id); -- { serverError BAD_ARGUMENTS }
WITH q AS (SELECT 1 AS x) SELECT x FROM Q; -- { serverError UNKNOWN_TABLE }
SELECT T.* FROM t_ciq_left AS t; -- { serverError UNKNOWN_IDENTIFIER }
SELECT x FROM t_ciq_left ARRAY JOIN Arr AS X; -- { serverError UNKNOWN_IDENTIFIER }

SET enable_case_insensitive_columns = 1;

SELECT '-- USING';
SELECT L, R FROM t_ciq_left JOIN t_ciq_right USING (ID) ORDER BY L;
SELECT ID, L, R FROM t_ciq_left JOIN t_ciq_right USING (ID) ORDER BY L;
SELECT iD, Id, id FROM t_ciq_left JOIN t_ciq_right USING (ID) ORDER BY L;
SELECT * FROM t_ciq_left JOIN t_ciq_right USING (ID) ORDER BY L;
SELECT L, R FROM t_ciq_left LEFT JOIN t_ciq_right USING (ID) ORDER BY L;
SELECT L, R, T FROM t_ciq_left JOIN t_ciq_right USING (ID) JOIN t_ciq_third USING (ID) ORDER BY L;
SELECT ID, L, T FROM t_ciq_left JOIN t_ciq_right USING (ID) JOIN t_ciq_third USING (ID) ORDER BY L;
SELECT L, R FROM t_ciq_left AS a JOIN t_ciq_right AS b USING (id) ORDER BY L;
-- The exact name wins on each side.
SELECT S, R FROM t_ciq_siblings JOIN t_ciq_right USING (id);
SELECT S, R FROM t_ciq_siblings JOIN t_ciq_right USING (Id);
SELECT S, R FROM t_ciq_siblings JOIN t_ciq_right USING (ID); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT S, R FROM t_ciq_right JOIN t_ciq_siblings USING (ID); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT L, R FROM t_ciq_left JOIN t_ciq_right USING (ID, id); -- { serverError BAD_ARGUMENTS }
SELECT L, R FROM t_ciq_left JOIN t_ciq_right USING (Missing); -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- EXCEPT';
SELECT * EXCEPT (ID) FROM t_ciq_left ORDER BY Id;
SELECT * EXCEPT STRICT (ID, l) FROM t_ciq_left ORDER BY Id;
SELECT * EXCEPT (id) FROM t_ciq_siblings;
SELECT * EXCEPT (ID) FROM t_ciq_siblings; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * EXCEPT STRICT (Missing) FROM t_ciq_left; -- { serverError BAD_ARGUMENTS }
SELECT * EXCEPT (Missing) FROM t_ciq_left ORDER BY Id;
-- A regular expression is matched as written.
SELECT * EXCEPT ('^id$') FROM t_ciq_left ORDER BY Id;

SELECT '-- REPLACE';
SELECT * REPLACE (Id + 100 AS ID) FROM t_ciq_left ORDER BY L;
SELECT * REPLACE STRICT (upper(L) AS l) FROM t_ciq_left ORDER BY Id;
SELECT * REPLACE (1 AS ID) FROM t_ciq_siblings; -- { serverError AMBIGUOUS_IDENTIFIER }
-- The exact name wins.
SELECT * REPLACE (7 AS Id, 8 AS ID) FROM t_ciq_left ORDER BY L;
SELECT * REPLACE STRICT (1 AS Missing) FROM t_ciq_left; -- { serverError BAD_ARGUMENTS }

SELECT '-- COLUMNS list';
SELECT COLUMNS(ID, l) FROM t_ciq_left ORDER BY Id;
SELECT t.COLUMNS(ID, l) FROM t_ciq_left AS t ORDER BY Id;
SELECT COLUMNS(id, S) FROM t_ciq_siblings;
SELECT COLUMNS(ID) FROM t_ciq_siblings; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t.COLUMNS(ID) FROM t_ciq_siblings AS t; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT COLUMNS(Missing) FROM t_ciq_left; -- { serverError UNKNOWN_IDENTIFIER }
-- A regular expression is matched as written.
SELECT COLUMNS('^id$') FROM t_ciq_siblings;

SELECT '-- INTERPOLATE';
SELECT number AS n, number * 10 AS Val FROM numbers(3) WHERE number != 1 ORDER BY n WITH FILL INTERPOLATE (VAL AS VAL + 1);
SELECT number AS n, number * 10 AS Val FROM numbers(3) WHERE number != 1 ORDER BY n WITH FILL INTERPOLATE (val AS Val + 1);
SELECT number AS n, number * 10 AS Val FROM numbers(3) ORDER BY n WITH FILL INTERPOLATE (Val AS Val, VAL AS VAL); -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT number AS n, 1 AS Val, 2 AS val FROM numbers(3) ORDER BY n WITH FILL INTERPOLATE (VAL AS VAL); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- named windows';
SELECT Id, count() OVER W FROM t_ciq_left WINDOW w AS (ORDER BY Id) ORDER BY Id;
SELECT Id, count() OVER (W ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t_ciq_left WINDOW w AS (ORDER BY Id) ORDER BY Id;
SELECT Id, count() OVER w2 FROM t_ciq_left WINDOW w1 AS (PARTITION BY L), w2 AS (W1 ORDER BY Id) ORDER BY Id;
-- The exact name wins.
SELECT Id, count() OVER W FROM t_ciq_left WINDOW w AS (ORDER BY Id), W AS (ORDER BY Id DESC) ORDER BY Id;
SELECT count() OVER wIN FROM t_ciq_left WINDOW win AS (ORDER BY Id), Win AS (ORDER BY L); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT count() OVER missing FROM t_ciq_left WINDOW w AS (ORDER BY Id); -- { serverError BAD_ARGUMENTS }

SELECT '-- CTE names and table aliases';
WITH q AS (SELECT 1 AS x) SELECT x FROM Q;
WITH q AS (SELECT 1 AS x) SELECT x FROM numbers(1) AS n JOIN Q ON 1;
WITH q AS (SELECT 1 AS x), r AS (SELECT x + 1 AS y FROM Q) SELECT y FROM R;
WITH q AS (SELECT 1 AS x) SELECT 1 IN Q;
WITH q AS (SELECT 1 AS x) SELECT (SELECT x FROM Q);
-- The exact name wins.
WITH q AS (SELECT 1 AS x), Q AS (SELECT 2 AS x) SELECT x FROM q;
WITH qq AS (SELECT 1 AS x), Qq AS (SELECT 2 AS x) SELECT x FROM QQ; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT T.* FROM t_ciq_left AS t ORDER BY Id;
SELECT T_CIQ_LEFT.* FROM t_ciq_left ORDER BY Id;
SELECT T_CIQ_RIGHT.* FROM t_ciq_right AS T_ciq_right ORDER BY id;
SELECT A.*, B.R FROM t_ciq_left AS a JOIN t_ciq_right AS b ON a.Id = b.id;
SELECT T.* FROM t_ciq_left AS tT JOIN t_ciq_right AS Tt ON tT.Id = Tt.id; -- { serverError UNKNOWN_IDENTIFIER }
SELECT TT.* FROM t_ciq_left AS tT JOIN t_ciq_right AS Tt ON tT.Id = Tt.id; -- { serverError AMBIGUOUS_IDENTIFIER }
-- Tables of the database are found only as written.
SELECT count() FROM T_CIQ_LEFT; -- { serverError UNKNOWN_TABLE }
WITH q AS (SELECT 1 AS x) SELECT x FROM Missing; -- { serverError UNKNOWN_TABLE }

SELECT '-- ARRAY JOIN aliases';
SELECT Id, x FROM t_ciq_left ARRAY JOIN Arr AS X ORDER BY Id, x;
SELECT Id, X FROM t_ciq_left ARRAY JOIN arr AS X ORDER BY Id, X;
SELECT Id, ARR FROM t_ciq_left ARRAY JOIN Arr AS arr; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- global WITH aliases';
WITH 5 AS Five SELECT (SELECT FIVE + 1);

SELECT '-- table function arguments are resolved as written';
SELECT 10 AS K, sum(k) FROM remote('127.0.0.{1,2}', view(SELECT number AS k FROM numbers(3)), cityHash64(k));
SELECT 10 AS K, sum(k) FROM remote('127.0.0.{1,2}', view(SELECT number AS k FROM numbers(3)), cityHash64(k)) SETTINGS enable_case_insensitive_columns = 0;

DROP TABLE t_ciq_left;
DROP TABLE t_ciq_right;
DROP TABLE t_ciq_third;
DROP TABLE t_ciq_siblings;
