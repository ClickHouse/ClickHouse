SET allow_suspicious_ttl_expressions = 0;

-- A TTL that reads a column named like one of its expressions, or whose result has the name of a column, used the column in
-- place of the expression in TTL merges, so `DELETE WHERE` deleted rows that its condition excludes.

DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_alter;
DROP TABLE IF EXISTS t_ok;
DROP TABLE IF EXISTS t_legacy;
DROP TABLE IF EXISTS t_legacy2;
DROP TABLE IF EXISTS t_legacy3;

-- Refused at CREATE.
CREATE TABLE t_bad (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE `equals(a, b)` = 7 AND a = b; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE a = b AND `equals(a, b)` = 7; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, d DateTime, `plus(d, toIntervalDay(1))` DateTime) ENGINE = MergeTree ORDER BY k
    TTL if(`plus(d, toIntervalDay(1))` > d, d + toIntervalDay(1), d); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, d DateTime, `plus(d, toIntervalDay(1))` DateTime,
    x UInt8 TTL if(`plus(d, toIntervalDay(1))` > d, d + toIntervalDay(1), d)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, a UInt8, b UInt8, `equals(a, b)` UInt8, x UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(`equals(a, b)` * 0 + (a = b)); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, x UInt64, `_CAST(sum(x), 'UInt64')` UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(x); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, a UInt8, b UInt8, `equals(a, b)` UInt8, x UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(a = b); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, `1` UInt64, x UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(1); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, x UInt64, `sum(x)` UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(x); -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (a UInt8, b UInt8, `a = b` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE a = b; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, d DateTime, `d + toIntervalDay(1)` DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (a UInt8, b UInt8, `has(array(b), a)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE `has(array(b), a)` = 7 AND a IN [b]; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, `flag x` UInt8, "`flag x`" UInt8, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d DELETE WHERE `flag x`; -- { serverError BAD_TTL_EXPRESSION }
CREATE TABLE t_bad (k UInt8, `d x` DateTime, "`d x`" DateTime) ENGINE = MergeTree ORDER BY k TTL `d x`; -- { serverError BAD_TTL_EXPRESSION }

CREATE TABLE t_src (a UInt8, b UInt8, d DateTime) ENGINE = Memory;
CREATE TABLE t_bad ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY DELETE WHERE `equals(a, b)` = 1 AND a = b
    EMPTY AS SELECT a, b, a = b, d FROM t_src; -- { serverError BAD_TTL_EXPRESSION }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_bad';

-- Refused at ALTER, when the ALTER introduces the collision.
CREATE TABLE t_alter (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_alter MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE `equals(a, b)` = 7 AND a = b; -- { serverError BAD_TTL_EXPRESSION }
INSERT INTO t_alter VALUES (1, 2, 7, '2000-01-01 00:00:00'), (1, 1, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_alter FINAL;
SELECT arraySort(groupArray((a, b))) FROM t_alter;
DROP TABLE t_alter;

CREATE TABLE t_alter (a UInt8, b UInt8, d DateTime) ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY DELETE WHERE a = b;
ALTER TABLE t_alter ADD COLUMN `a = b` UInt8; -- { serverError BAD_TTL_EXPRESSION }
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_alter' ORDER BY position;
DROP TABLE t_alter;

CREATE TABLE t_alter (a UInt8, b UInt8, c UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE c = 7 AND a = b;
ALTER TABLE t_alter RENAME COLUMN c TO `equals(a, b)`; -- { serverError BAD_TTL_EXPRESSION }
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_alter' ORDER BY position;
DROP TABLE t_alter;

-- Accepted and evaluated correctly: the column is renamed, or present but not read, or the parts are columns or subqueries.
CREATE TABLE t_ok (a UInt8, b UInt8, e UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE e = 7 AND a = b;
INSERT INTO t_ok VALUES (1, 2, 7, '2000-01-01 00:00:00'), (1, 1, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray((a, b)) FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE a = b;
INSERT INTO t_ok VALUES (1, 2, 7, '2000-01-01 00:00:00'), (1, 1, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray((a, b)) FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (a UInt8, flag UInt8, d DateTime) ENGINE = MergeTree ORDER BY a TTL d DELETE WHERE flag;
INSERT INTO t_ok VALUES (1, 1, '2000-01-01 00:00:00'), (2, 0, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray(a) FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (a UInt8, `flag x` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a TTL d DELETE WHERE `flag x`;
INSERT INTO t_ok VALUES (1, 1, '2000-01-01 00:00:00'), (2, 0, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray(a) FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (a UInt8, b UInt8, `has(array(b), a)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE a IN [b];
INSERT INTO t_ok VALUES (1, 2, 7, '2000-01-01 00:00:00'), (1, 1, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray((a, b)) FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (k UInt8, x UInt64, y UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(x);
INSERT INTO t_ok VALUES (1, 100, 7, '2000-01-01 00:00:00'), (1, 11, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT k, y, x FROM t_ok;
DROP TABLE t_ok;

CREATE TABLE t_ok (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE a = (SELECT 1), d + INTERVAL 1 DAY DELETE WHERE b IN (SELECT 3);
INSERT INTO t_ok VALUES (1, 2, 7, '2000-01-01 00:00:00'), (2, 3, 7, '2000-01-01 00:00:00'), (2, 2, 7, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_ok FINAL;
SELECT groupArray((a, b)) FROM t_ok;
DROP TABLE t_ok;

-- A table created with the setting keeps working, and only an ALTER that adds another such rule is refused.
SET allow_suspicious_ttl_expressions = 1;
CREATE TABLE t_legacy (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY DELETE WHERE `equals(a, b)` = 7 AND a = b;
CREATE TABLE t_legacy2 (a UInt8, b UInt8, `equals(a, b)` UInt8, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 100 YEAR DELETE WHERE `equals(a, b)` = 7 AND a = b;
CREATE TABLE t_legacy3 (k UInt8, d DateTime, `plus(d, toIntervalDay(1))` DateTime,
    x UInt8 TTL if(`plus(d, toIntervalDay(1))` > d, d + toIntervalDay(1), d)) ENGINE = MergeTree ORDER BY k;
SET allow_suspicious_ttl_expressions = 0;

ALTER TABLE t_legacy ADD COLUMN z UInt8;
ALTER TABLE t_legacy MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE a = b AND `equals(a, b)` = 7; -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE t_legacy MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE a = b AND `equals(a, b)` = 7 SETTINGS allow_suspicious_ttl_expressions = 1;

ALTER TABLE t_legacy2 MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE `equals(a, b)` = 7 AND a = b; -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE t_legacy2 MODIFY TTL d + INTERVAL 100 YEAR DELETE WHERE `equals(a, b)` = 7 AND a = b;
ALTER TABLE t_legacy2 MODIFY TTL d + INTERVAL 100 YEAR DELETE WHERE `equals(a, b)` = 7 AND a = b,
    d + INTERVAL 100 YEAR DELETE WHERE `equals(a, b)` = 7 AND a = b; -- { serverError BAD_TTL_EXPRESSION }

ALTER TABLE t_legacy3 RENAME COLUMN x TO y;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_legacy3' ORDER BY position;

DETACH TABLE t_legacy;
ATTACH TABLE t_legacy;
ALTER TABLE t_legacy ADD COLUMN z2 UInt8;
ALTER TABLE t_legacy REMOVE TTL;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_legacy' ORDER BY position;

DROP TABLE t_legacy;
DROP TABLE t_legacy2;
DROP TABLE t_legacy3;
DROP TABLE t_src;
