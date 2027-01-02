-- A division that throws for its constant arguments does not fail a query if no row needs its value.

SET short_circuit_function_evaluation = 'enable';
SET allow_suspicious_low_cardinality_types = 1;

SELECT 'CASE';
SELECT CASE 1
    WHEN 0 THEN intDiv(CAST(1 AS Nullable(Int32)), CAST(0 AS Nullable(Int32)))
    WHEN 1 THEN 1
    ELSE intDiv(CAST(2 AS Nullable(Int32)), CAST(0 AS Nullable(Int32)))
END;
SELECT CASE 1 WHEN 0 THEN intDiv(1, 0) WHEN 1 THEN 1 ELSE intDiv(2, 0) END;
SELECT CASE number WHEN 0 THEN 1 WHEN 1 THEN 2 ELSE intDiv(3, 0) END FROM numbers(2) ORDER BY number;
WITH 0 AS n SELECT CASE n WHEN 0 THEN 0 ELSE intDiv(number, n) END FROM numbers(2);

SELECT 'Both arguments are constants';
SELECT if(number < 5, 1, intDiv(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, 1 % 0) FROM numbers(2);
SELECT if(number < 5, 1, positiveModulo(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, moduloLegacy(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, gcd(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, lcm(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, toDecimal32(1, 1) / 0) FROM numbers(2);
SELECT if(number < 5, 1, intDiv(toInt8(-128), toInt8(-1))) FROM numbers(2);
SELECT if(number < 5, 1, intDiv(1, 0.001)) FROM numbers(2);
SELECT if(number < 5, 1, 1 + intDiv(1, 0)) FROM numbers(2);
SELECT if(number < 5, 1, intDiv(toNullable(1), 0)) FROM numbers(2);
SELECT if(number < 5, 1, intDiv(1, toLowCardinality(0))) FROM numbers(2);
SELECT if(number < 5, [1], intDiv([1, 2], 0)) FROM numbers(2);
SELECT if(number < 5, tuple(1), intDiv(tuple(1), 0)) FROM numbers(2);

SELECT 'The divisor is a constant';
-- The columns are read from a table: a conversion of `number` is lazy itself, which makes the division of it lazy too.
SELECT
    if(c, 1, intDiv(u8, 0)),
    if(c, 1, intDiv(u64, 0)),
    if(c, 1, intDiv(i32, 0)),
    if(c, 1, intDiv(i64, 0)),
    if(c, 1, intDiv(u256, 0)),
    if(c, 1, intDiv(n, 0)),
    if(c, 1, intDiv(lc, 0)),
    if(c, 1, intDiv(d, 0)),
    if(c, 1, intDiv(d, 0.0)),
    if(c, 1, intDiv(u64, toDecimal32(0, 1))),
    if(c, [1], intDiv(a, 0)),
    if(c, [1], intDiv(u64, [1, 0])),
    if(c, tuple(1), intDiv(t, 0))
FROM values(
    'c UInt8, u8 UInt8, u64 UInt64, i32 Int32, i64 Int64, u256 UInt256, n Nullable(UInt64), lc LowCardinality(UInt64), d Decimal(9, 2), a Array(UInt64), t Tuple(UInt64)',
    (1, 1, 1, 1, 1, 1, 1, 1, 1, [1, 2], tuple(1)));
SELECT
    if(c, 1, u64 % 0),
    if(c, 1, i32 % 0),
    if(c, 1, ip % 0),
    if(c, 1, positiveModulo(u64, 0)),
    if(c, 1, positiveModulo(i32, 0)),
    if(c, 1, moduloLegacy(u64, 0)),
    if(c, 1, moduloLegacy(i32, 0))
FROM values('c UInt8, u64 UInt64, i32 Int32, ip IPv4', (1, 1, 1, '0.0.0.1'));

SELECT 'Other functions';
SELECT multiIf(number < 5, 1, number < 6, intDiv(1, 0), intDiv(2, 0)) FROM numbers(2);
SELECT number < 5 OR intDiv(1, 0) FROM numbers(2);
SELECT number >= 5 AND intDiv(1, 0) FROM numbers(2);
SELECT count() FROM numbers(2) WHERE number < 5 OR intDiv(1, 0);
SELECT count() FROM numbers(2) WHERE number >= 5 AND intDiv(1, 0);
SELECT ifNull(toNullable(number), intDiv(1, 0)) FROM numbers(2) ORDER BY number;
SELECT coalesce(toNullable(number), intDiv(1, 0)) FROM numbers(2) ORDER BY number;
SELECT arrayMap(x -> if(x < 5, 1, intDiv(1, 0)), [1, 2]);
SELECT arrayMap(x -> if(x < 5, 1, intDiv(x, 0)), [1, 2]);
SELECT sum(if(number < 5, 0, intDiv(number, 0))) FROM numbers(2);

SELECT 'The result is still a constant';
SELECT count() FROM numbers(CASE WHEN 0 = 0 THEN 10 ELSE intDiv(100, 0) END);
SELECT count() FROM numbers(multiIf(0, intDiv(1, 0), 1, 10, 5));
SELECT tupleElement((10, 20, 30), intDiv(4, 2));
SELECT number FROM numbers(10) ORDER BY number LIMIT intDiv(4, 2);
SELECT number FROM numbers(5) ORDER BY number LIMIT CASE WHEN 0 = 0 THEN 2 ELSE intDiv(100, 0) + 1 END;

SELECT 'An unreachable division has no effect on the result type and on the keys';
SELECT multiIf(0, intDiv(1, 0), 1, 5, 7) AS r, count() FROM numbers(3) GROUP BY ROLLUP(r) ORDER BY ALL;
SELECT if(1, 'x', intDiv(1, 0)), if(1, 'x', 1 OR intDiv(1, 0)), if(1, 'x', divideExact(toDecimal32(1, 1), 0))
SETTINGS use_variant_as_common_type = 0, enable_function_early_short_circuit = 1;

SELECT 'The value is needed';
SELECT intDiv(1, 0); -- { serverError ILLEGAL_DIVISION }
SELECT CASE 0 WHEN 0 THEN intDiv(1, 0) ELSE 1 END; -- { serverError ILLEGAL_DIVISION }
SELECT if(number = 0, 1, intDiv(1, 0)) FROM numbers(2); -- { serverError ILLEGAL_DIVISION }
SELECT if(number = 0, 1, intDiv(number, 0)) FROM numbers(2); -- { serverError ILLEGAL_DIVISION }
SELECT if(number < 5, 1, intDiv(1, 0)) FROM numbers(2) SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError ILLEGAL_DIVISION }

SELECT 'The division that is not needed is not recorded in system.errors';
DROP TABLE IF EXISTS query_ids;
CREATE TABLE query_ids (id String, value Int64) ENGINE = Memory;
INSERT INTO query_ids SELECT queryID(), if(number < 5, 1, intDiv(1, 0)) FROM numbers(2);
SELECT value, count() FROM query_ids GROUP BY value;
SELECT groupArray(name) FROM system.errors WHERE query_id IN (SELECT id FROM query_ids);
DROP TABLE query_ids;
