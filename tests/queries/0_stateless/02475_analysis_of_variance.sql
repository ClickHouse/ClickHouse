SELECT analysisOfVariance(number, number % 2) FROM numbers(10) FORMAT Null;
SELECT analysisOfVariance(number :: Decimal32(5), number % 2) FROM numbers(10) FORMAT Null;
SELECT analysisOfVariance(number :: Decimal256(5), number % 2) FROM numbers(10) FORMAT Null;

SELECT analysisOfVariance(1.11, -20); -- { serverError BAD_ARGUMENTS }
SELECT analysisOfVariance(1.11, 20 :: UInt128); -- { serverError BAD_ARGUMENTS }
SELECT analysisOfVariance(1.11, 9000000000000000); -- { serverError BAD_ARGUMENTS }

SELECT analysisOfVariance(number, number % 2), analysisOfVariance(100000000000000000000., number % 65535) FROM numbers(1048575);

-- The F-distribution CDF rounds to 1, but the upper-tail probability is still representable.
-- F = 857142.857..., p = 5.31877121558e-26.
WITH analysisOfVariance(
    if(number < 6, number * 0.001, 1 + (toFloat64(number) - 6) * 0.001),
    toUInt8(number >= 6)) AS result
SELECT
    result.1 > 800000,
    result.2 > 0,
    abs(result.2 / 5.318771215583917e-26 - 1) < 1e-5
FROM numbers(12);

-- A normal upper-tail probability must not change.
WITH analysisOfVariance(
    if(number < 3, toFloat64(number), toFloat64(number) - 2),
    toUInt8(number >= 3)) AS result
SELECT abs(result.2 - 0.28786413472669053) < 1e-12
FROM numbers(6);
