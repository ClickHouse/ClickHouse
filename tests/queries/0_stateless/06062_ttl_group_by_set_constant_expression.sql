-- An expression of `SET` in `TTL ... GROUP BY` can be a constant although it has an aggregate function.
-- The rows aggregated by such a `TTL` get the value of the constant.

DROP TABLE IF EXISTS t_ttl_set_constant;

CREATE TABLE t_ttl_set_constant (k UInt32, d DateTime, x UInt64, s String, n Nullable(Int32), b UInt8)
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 MONTH GROUP BY k SET x = max(x), s = toTypeName(count()), n = max(n) + NULL, b = isNull(count());

-- The last row is not expired and stays as it is.
INSERT INTO t_ttl_set_constant VALUES (1, '2000-01-01 00:00:00', 10, 'a', 1, 1), (1, '2000-01-01 00:00:00', 20, 'b', 2, 1), (2, '2000-01-01 00:00:00', 30, 'c', 3, 1), (3, '2100-01-01 00:00:00', 40, 'd', 4, 1);

OPTIMIZE TABLE t_ttl_set_constant FINAL;

SELECT k, x, s, n, b FROM t_ttl_set_constant ORDER BY k;

DROP TABLE t_ttl_set_constant;
