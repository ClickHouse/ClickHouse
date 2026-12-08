-- The aggregate functions of a subquery in a `TTL ... GROUP BY ... SET` assignment belong to the subquery,
-- not to the TTL aggregation, and the table loads again after `DETACH`.

DROP TABLE IF EXISTS t_ttl_subquery_aggregate;
DROP TABLE IF EXISTS t_ttl_allowed;

CREATE TABLE t_ttl_allowed (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_ttl_allowed VALUES (1);

CREATE TABLE t_ttl_subquery_aggregate (k UInt64, x UInt64, d DateTime)
ENGINE = MergeTree ORDER BY k
TTL d GROUP BY k SET x = max(x) + toUInt64(0 AND k IN (SELECT max(k) FROM t_ttl_allowed));

INSERT INTO t_ttl_subquery_aggregate VALUES (1, 2, '2100-01-01');

DETACH TABLE t_ttl_subquery_aggregate;
ATTACH TABLE t_ttl_subquery_aggregate;

SELECT * FROM t_ttl_subquery_aggregate;

DROP TABLE t_ttl_subquery_aggregate;
DROP TABLE t_ttl_allowed;
