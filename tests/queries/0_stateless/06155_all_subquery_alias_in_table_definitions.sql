-- The parser rewrites `x op ALL (subquery)` into an expression that refers to the rewritten subquery by a generated
-- alias. That alias must not be refused in the definitions of a table, must stay visible with
-- `enable_global_with_statement = 0`, and must be usable by the `IN` subquery of `= ALL` in a TTL expression,
-- which is analyzed by the legacy `ExpressionAnalyzer`.

SELECT 1 = ALL (SELECT 1) SETTINGS enable_global_with_statement = 0;
SELECT 2 = ALL (SELECT 1) SETTINGS enable_global_with_statement = 0;
SELECT 2 = ALL (SELECT 1 WHERE 0) SETTINGS enable_global_with_statement = 0;
SELECT 1 < ALL (SELECT 2) SETTINGS enable_global_with_statement = 0;

DROP VIEW IF EXISTS v_all;
CREATE VIEW v_all AS SELECT number, number = ALL (SELECT 1) AS r FROM numbers(3);
SELECT * FROM v_all ORDER BY number SETTINGS enable_global_with_statement = 0;
DROP VIEW v_all;

DROP TABLE IF EXISTS t_all;
CREATE TABLE t_all
(
    x UInt8,
    d Date,
    CONSTRAINT a ASSUME x < ALL (SELECT 10)
)
ENGINE = MergeTree ORDER BY tuple()
TTL d + INTERVAL 1 DAY DELETE WHERE x = ALL (SELECT 1);

ALTER TABLE t_all ADD CONSTRAINT b ASSUME x >= ALL (SELECT 0);

INSERT INTO t_all VALUES (1, '2000-01-01'), (2, '2000-01-01');
OPTIMIZE TABLE t_all FINAL;
SELECT * FROM t_all;

-- An empty right-hand side: `x = ALL` is vacuously true and the TTL deletes every row.
ALTER TABLE t_all MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE x = ALL (SELECT 2 WHERE 0);
INSERT INTO t_all VALUES (5, '2000-01-01');
OPTIMIZE TABLE t_all FINAL;
SELECT count() FROM t_all;

-- Several distinct values: `x = ALL` is false, nothing is deleted.
ALTER TABLE t_all MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE x <= ALL (SELECT 3) AND x = ALL (SELECT arrayJoin([2, 3]));
INSERT INTO t_all VALUES (2, '2000-01-01');
OPTIMIZE TABLE t_all FINAL;
SELECT * FROM t_all;

DROP TABLE t_all;

