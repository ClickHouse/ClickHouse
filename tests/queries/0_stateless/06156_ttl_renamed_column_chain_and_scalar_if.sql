-- Renaming a column named like an action of the TTL changes the action names of the functions over it,
-- which must not become the name of another column: here `modulo(a, 2_UInt8)` is renamed, and the parent
-- `plus` would get the name of the third column, so the TTL would read its zero instead of computing 2.
DROP TABLE IF EXISTS t_ttl_rename_chain;
CREATE TABLE t_ttl_rename_chain
(
    a Int64,
    `modulo(a, 2_UInt8)` Int64,
    `plus(__analyze_expression_column_0, 1_UInt8)` Int64,
    d DateTime
)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(`plus(__analyze_expression_column_0, 1_UInt8)` + (`modulo(a, 2_UInt8)` + 1) + a % 2);
INSERT INTO t_ttl_rename_chain VALUES (1, 1, 0, now() - INTERVAL 1 DAY);
OPTIMIZE TABLE t_ttl_rename_chain FINAL;
SELECT count() FROM t_ttl_rename_chain;
DROP TABLE t_ttl_rename_chain;

-- The source columns of `TTL ... DELETE WHERE` are taken after the scalar subqueries are executed, so an
-- `if` over a scalar subquery keeps the branch that is actually taken.
DROP TABLE IF EXISTS t_ttl_scalar_if;
CREATE TABLE t_ttl_scalar_if (d DateTime, a UInt8, b UInt8)
ENGINE = MergeTree ORDER BY tuple()
TTL d DELETE WHERE if((SELECT max(toUInt8(dummy + 1)) FROM system.one), a, b);
INSERT INTO t_ttl_scalar_if VALUES ('2100-01-01', 1, 0);
SELECT count() FROM t_ttl_scalar_if;
DROP TABLE t_ttl_scalar_if;

-- A signed condition from a scalar subquery is folded after the subquery is executed, as it always was.
DROP TABLE IF EXISTS t_ttl_scalar_signed_if;
CREATE TABLE t_ttl_scalar_signed_if (d DateTime, a UInt8, b UInt8)
ENGINE = MergeTree ORDER BY tuple()
TTL d DELETE WHERE if(toInt8((SELECT 1)), a, b);
INSERT INTO t_ttl_scalar_signed_if VALUES ('2100-01-01', 1, 0);
DETACH TABLE t_ttl_scalar_signed_if;
ATTACH TABLE t_ttl_scalar_signed_if;
SELECT * FROM t_ttl_scalar_signed_if;
DROP TABLE t_ttl_scalar_signed_if;
