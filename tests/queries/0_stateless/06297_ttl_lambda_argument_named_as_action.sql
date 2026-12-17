-- A lambda argument with the name of an action of its body must not be taken for that action.

DROP TABLE IF EXISTS t_ttl_lambda_argument;

CREATE TABLE t_ttl_lambda_argument (a Int64, d DateTime)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(arraySum(arrayMap(`plus(a, 1_UInt8)` -> `plus(a, 1_UInt8)` + (a + 1), [toInt64(0)])));

INSERT INTO t_ttl_lambda_argument VALUES (1, now() - INTERVAL 1 DAY), (2, now() - INTERVAL 10 DAY);
SELECT count() FROM t_ttl_lambda_argument;
OPTIMIZE TABLE t_ttl_lambda_argument FINAL;
SELECT a FROM t_ttl_lambda_argument ORDER BY a;

DROP TABLE t_ttl_lambda_argument;
