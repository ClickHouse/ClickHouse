-- A column named like an action of the TTL is renamed to a unique name, which must not be the name of a
-- lambda argument: otherwise the lambda would take its argument instead of capturing the column, and the
-- TTL would be one day shorter, so the row would be deleted before it expires.
DROP TABLE IF EXISTS t_ttl_rename_lambda;
CREATE TABLE t_ttl_rename_lambda
(
    a Int64,
    `modulo(a, 2_UInt8)` Int64,
    d DateTime
)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(
    `modulo(a, 2_UInt8)` + a % 2
    + arraySum(arrayMap(__analyze_expression_column_0 -> `modulo(a, 2_UInt8)` + __analyze_expression_column_0, [toInt64(0)])));
INSERT INTO t_ttl_rename_lambda VALUES (1, 1, now() - INTERVAL 2 DAY);
OPTIMIZE TABLE t_ttl_rename_lambda FINAL;
SELECT count() FROM t_ttl_rename_lambda;
DROP TABLE t_ttl_rename_lambda;
