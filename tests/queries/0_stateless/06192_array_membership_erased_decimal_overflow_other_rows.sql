-- An integer needle overflowing a `Decimal` element held in a `Dynamic` must not make another row of
-- the same block lose its match: only the overflowing position answers as no match.

SET allow_experimental_dynamic_type = 1;

DROP TABLE IF EXISTS t_overflow;
CREATE TABLE t_overflow (id UInt8, a Array(Dynamic), n Int64) ENGINE = Memory;
INSERT INTO t_overflow VALUES
    (0, [toDecimal32('0', 9)::Dynamic], 0),
    (1, [toDecimal32('0', 9)::Dynamic], 10000000000),
    (2, [toDecimal32('0', 9)::Dynamic, toDecimal32('0.5', 9)::Dynamic], 0),
    (3, [toDecimal32('0.5', 9)::Dynamic, toDecimal32('0', 9)::Dynamic], -10000000000),
    -- 2^55 scaled by 10^9 wraps around to 0 without the overflow check, which must not count as a match.
    (4, [toDecimal32('0', 9)::Dynamic], 36028797018963968),
    (5, [toDecimal32('0.5', 9)::Dynamic, toDecimal32('0', 9)::Dynamic], 0);

SELECT id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_overflow WHERE id = 0;
SELECT id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_overflow ORDER BY id;

SELECT id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_overflow WHERE id = 4;

DROP TABLE t_overflow;
