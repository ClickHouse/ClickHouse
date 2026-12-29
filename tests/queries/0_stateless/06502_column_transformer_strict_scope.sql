-- STRICT applies only to the column transformer it is written on, not to the transformers after it.

DROP TABLE IF EXISTS t_strict_scope;
CREATE TABLE t_strict_scope (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY b;
INSERT INTO t_strict_scope VALUES (1, 2);

SELECT formatQuerySingleLine('SELECT * EXCEPT STRICT a REPLACE (5 AS missing) FROM t');
SELECT formatQuerySingleLine('SELECT * REPLACE STRICT (5 AS b) EXCEPT missing FROM t');
SELECT formatQuerySingleLine('SELECT * EXCEPT STRICT a APPLY toString EXCEPT c REPLACE STRICT (5 AS b) FROM t');

SELECT * EXCEPT STRICT a REPLACE (5 AS missing) FROM t_strict_scope;
SELECT t.* REPLACE STRICT (5 AS b) EXCEPT missing FROM t_strict_scope AS t;
SELECT COLUMNS('^[ab]$') EXCEPT STRICT a EXCEPT missing FROM t_strict_scope;
SELECT t.COLUMNS(a, b) REPLACE STRICT (5 AS b) REPLACE (6 AS missing) FROM t_strict_scope AS t;

INSERT INTO t_strict_scope (* EXCEPT STRICT a EXCEPT missing) VALUES (3);
SELECT * FROM t_strict_scope ORDER BY b;
OPTIMIZE TABLE t_strict_scope FINAL DEDUPLICATE BY * EXCEPT STRICT a EXCEPT missing;

-- STRICT still applies to its own transformer when it is not the first one.
SELECT * EXCEPT a REPLACE STRICT (5 AS missing) FROM t_strict_scope; -- { serverError BAD_ARGUMENTS }
SELECT * EXCEPT STRICT a REPLACE STRICT (5 AS missing) FROM t_strict_scope; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_strict_scope;
