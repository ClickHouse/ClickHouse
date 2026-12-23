-- The aggregate functions of a subquery in a `TTL ... GROUP BY ... SET` assignment belong to the subquery,
-- not to the TTL aggregation, and the table loads again after `DETACH`.
-- The subquery reads a table with an explicit database: an unqualified one would be looked up in the default database.

DROP TABLE IF EXISTS t_ttl_subquery_aggregate;

CREATE TABLE t_ttl_subquery_aggregate (k UInt64, x UInt64, d DateTime)
ENGINE = MergeTree ORDER BY k
TTL d GROUP BY k SET x = max(x) + toUInt64(0 AND k IN (SELECT max(dummy) + 1 FROM system.one));

INSERT INTO t_ttl_subquery_aggregate VALUES (1, 2, '2100-01-01');

DETACH TABLE t_ttl_subquery_aggregate;
ATTACH TABLE t_ttl_subquery_aggregate;

SELECT * FROM t_ttl_subquery_aggregate;

DROP TABLE t_ttl_subquery_aggregate;
