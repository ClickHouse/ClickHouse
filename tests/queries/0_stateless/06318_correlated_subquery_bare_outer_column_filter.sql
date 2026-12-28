-- https://github.com/ClickHouse/ClickHouse/issues/144183
-- A correlated subquery whose whole filter is a column of the outer query used to lose that column during decorrelation.

SET allow_correlated_subqueries = 1;

DROP TABLE IF EXISTS t_06318;
CREATE TABLE t_06318 (value UInt64, flag Bool) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_06318 VALUES (0, false), (10, true), (11, true);

SELECT value FROM t_06318 AS t1 WHERE exists(SELECT 1 FROM t_06318 AS t2 WHERE t1.value) ORDER BY value;
SELECT value FROM t_06318 AS t1 WHERE NOT exists(SELECT 1 FROM t_06318 AS t2 WHERE t1.value) ORDER BY value;
SELECT value FROM t_06318 AS t1 WHERE exists(SELECT t2.value FROM t_06318 AS t2 WHERE t1.flag) ORDER BY value;
SELECT value, (SELECT count() FROM t_06318 AS t2 WHERE t1.value) FROM t_06318 AS t1 ORDER BY value;

DROP TABLE t_06318;
