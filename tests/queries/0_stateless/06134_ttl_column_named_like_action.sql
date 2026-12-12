-- A column may have the name that the actions of an expression give to a subexpression of it:
-- `modulo(a, 2_UInt8)` for `a % 2`. The column must not be taken for the subexpression.

DROP TABLE IF EXISTS t_ttl_column_named_like_action;

CREATE TABLE t_ttl_column_named_like_action
(
    a Int64,
    `modulo(a, 2_UInt8)` Int16,
    d DateTime
)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(`modulo(a, 2_UInt8)` + a % 2);

-- The row expires in a day: `0 + 1 % 2` is 1.
INSERT INTO t_ttl_column_named_like_action VALUES (1, 0, now());
-- The row is expired: `-2 + 0 % 2` is -2.
INSERT INTO t_ttl_column_named_like_action VALUES (0, -2, now());

OPTIMIZE TABLE t_ttl_column_named_like_action FINAL;

SELECT a FROM t_ttl_column_named_like_action ORDER BY a;

DROP TABLE t_ttl_column_named_like_action;
