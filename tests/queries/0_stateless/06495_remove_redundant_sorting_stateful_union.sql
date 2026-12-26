-- Stateful function above UNION ALL must keep ORDER BY inside the UNION branches.
-- https://github.com/ClickHouse/ClickHouse/issues/146129

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
CREATE TABLE t1 (a Int32) ENGINE = Memory;
CREATE TABLE t2 (a Int32) ENGINE = Memory;
INSERT INTO t1 VALUES (2), (1);
INSERT INTO t2 VALUES (4), (3);

SELECT a, r
FROM (SELECT a, rowNumberInBlock() AS r FROM (SELECT a FROM t1 ORDER BY a UNION ALL SELECT a FROM t2 ORDER BY a))
ORDER BY a
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT a, r
FROM (SELECT a, rowNumberInBlock() AS r FROM (SELECT a FROM t1 ORDER BY a UNION ALL SELECT a FROM t2 ORDER BY a))
ORDER BY a
SETTINGS query_plan_remove_redundant_sorting = 0;

DROP TABLE t1;
DROP TABLE t2;
