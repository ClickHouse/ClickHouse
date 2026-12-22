-- https://github.com/ClickHouse/ClickHouse/issues/143535
-- A lambda parameter on the right side of `IN` in a table `TTL` predicate is the parameter, not a table.

DROP TABLE IF EXISTS t_ttl_lambda_in;
CREATE TABLE t_ttl_lambda_in (d DateTime, v UInt64)
ENGINE = MergeTree ORDER BY d
TTL d WHERE arrayExists(vals -> v IN vals, [[toUInt64(100)]]);

INSERT INTO t_ttl_lambda_in VALUES ('2000-01-01 00:00:00', 1), ('2000-01-01 00:00:00', 100);
OPTIMIZE TABLE t_ttl_lambda_in FINAL;
SELECT v FROM t_ttl_lambda_in ORDER BY v;

DROP TABLE t_ttl_lambda_in;
