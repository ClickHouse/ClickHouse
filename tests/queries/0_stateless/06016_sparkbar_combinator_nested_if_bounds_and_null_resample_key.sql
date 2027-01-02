-- A row rejected by a nested `-If` does not occupy its bucket: the untouched `groupBitAnd` state (255) must not be rendered.
SELECT concat('[', groupBitAndIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']'),
       concat('[', groupBitAndSparkbarIf(3, 0, 2)(number, toUInt8(1), number != 1), ']')
FROM numbers(3);
SELECT concat('[', groupBitAndIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3) SETTINGS max_block_size = 1;
SELECT concat('[', groupBitAndIfSparkbar(3, 0, 2)(number, toUInt8(1), number = 100), ']') FROM numbers(3);
SELECT number % 2 AS k, concat('[', groupBitAndIfSparkbar(3, 0, 2)(number % 3, toUInt8(1), number % 3 != 1), ']') FROM numbers(6) GROUP BY k ORDER BY k;

-- A negative bound on an unsigned axis is rejected instead of being reinterpreted as a huge unsigned value.
SELECT countSparkbar(2, 0, -1)(number) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT countSparkbar(2, -1, 10)(number) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT countSparkbar(2, toDate('2024-01-01'), -1)(toDate('2024-01-01')); -- { serverError BAD_ARGUMENTS }
SELECT concat('[', countSparkbar(2, 0, 1)(number), ']') FROM numbers(3);

-- `DateTime64` bounds with a finer scale than needed do not force the other bound into the finer units.
SELECT concat('[', countSparkbar(2, toDateTime64('2024-01-01', 3, 'UTC'), toDateTime64('2299-01-01', 3, 'UTC'))(toDateTime64('2024-01-01', 3, 'UTC')), ']');
SELECT concat('[', countSparkbar(2, toDateTime64('2024-01-01', 9, 'UTC'), toDateTime64('2299-01-01', 3, 'UTC'))(toDateTime64('2024-01-01', 3, 'UTC')), ']');
SELECT concat('[', countSparkbar(2, toDateTime64('2024-01-01 00:00:00.000000001', 9, 'UTC'), toDateTime64('2024-01-01 00:00:00.000000003', 9, 'UTC'))(toDateTime64('2024-01-01 00:00:00.000000001', 9, 'UTC')), ']');

-- A bare `NULL` resampling key with a non-negative `Int64` lower bound and an upper bound above the `Int64` range.
SELECT avgSparkbarResample(2, 0, 1, toInt64(9223372036854775807), 9223372036854775809, 1)(number, number, CAST(NULL AS Nullable(UInt64))) FROM numbers(2);
SELECT avgSparkbarResample(2, 0, 1, toInt64(9223372036854775807), 9223372036854775809, 1)(number, number, NULL) FROM numbers(2);

-- A bare `NULL` resampling key when the nested function respects nulls (no `Null` adapter is added around it).
SELECT anyRespectNullsSparkbarResample(2, 0, 1, 0, 2, 1)(number, number + 1, NULL) FROM numbers(2);
SELECT anyRespectNullsSparkbarResample(2, 0, 1, 0, 2, 1)(number, number + 1, NULL) FROM numbers(2) SETTINGS max_block_size = 1;
