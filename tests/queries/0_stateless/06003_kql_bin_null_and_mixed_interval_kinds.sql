-- `kqlBin(value, roundTo)` backs the Kusto Query Language's `bin()` and rounds `value` down to
-- the nearest multiple of `roundTo` (the `FunctionDocumentation` block of `kqlBin` in
-- src/Functions/Kusto/FunctionKQLBin.cpp). A timespan is an `Interval`, counted in integer ticks.
-- Two parts of that contract are checked here:
--   * a null literal on either side makes the whole result null, both in the KQL dialect and in
--     SQL, whether or not a column stands behind the null;
--   * two timespans whose `Interval` kinds differ are each normalized to nanoseconds before the
--     `floor(value / roundTo) * roundTo` arithmetic, so the result is a nanosecond count. A
--     calendar-length kind has no such factor and is rejected; a negative bin size is null.
-- The nanosecond normalization multiplies before the sign of the bin size is checked, so a bin
-- size whose nanosecond count overflows Int64 inverts that null contract. This is a pre-existing
-- defect, tracked in https://github.com/ClickHouse/ClickHouse/issues/136030 , and is not asserted
-- here: every operand below stays inside the Int64 tick range.

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print '-- bin() of a null literal is null, on either side --';
print a = bin(null, 1), b = bin(1, null), c = bin(null, null);
print d = bin(null, 1h), e = bin(datetime(2026-08-01 12:34:56), null);

SET dialect = 'clickhouse';

SELECT '-- the same short circuit from SQL, with and without a column behind the null --';
SELECT kqlBin(NULL, 5), kqlBin(5, NULL), kqlBin(NULL, NULL);
SELECT kqlBin(materialize(NULL), 5), kqlBin(5, materialize(NULL)), kqlBin(materialize(NULL), materialize(NULL));
SELECT kqlBin(NULL, toIntervalHour(1)), kqlBin(toIntervalHour(1), NULL);
-- `Nullable(Nothing)` is the type of a bare NULL, which is what the result is
SELECT toTypeName(kqlBin(NULL, 5)), toTypeName(kqlBin(materialize(NULL), 5)), toTypeName(NULL);

SELECT '-- two timespans of differing fixed-length kinds are counted in nanoseconds --';
-- 1500000ns rounded by 1ms = 1000000ns: one whole bin
SELECT kqlBin(toIntervalNanosecond(1500000), toIntervalMillisecond(1));
-- the mirror case, where the nanosecond side is the bin: 1500ms = 1500 bins of 1000000ns
SELECT kqlBin(toIntervalMillisecond(1500), toIntervalNanosecond(1000000));
-- a value shorter than the bin rounds down to zero
SELECT kqlBin(toIntervalNanosecond(7), toIntervalMicrosecond(1));
-- neither side is already in nanoseconds: 7s by 2000ms = 3 bins = 6000000000ns
SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(2000));
SELECT kqlBin(toIntervalHour(16), toIntervalMinute(7));
SELECT kqlBin(toIntervalDay(3), toIntervalHour(10));
SELECT kqlBin(toIntervalWeek(1), toIntervalDay(2));
SELECT toTypeName(kqlBin(toIntervalNanosecond(1500000), toIntervalMillisecond(1)));

SELECT '-- the bin is the floor, so a negative value rounds away from zero --';
-- -5m by 120s is -2.5 bins, which floors to -3 bins = -360000000000ns
SELECT kqlBin(toIntervalMinute(-5), toIntervalSecond(120));

SELECT '-- a negative bin size is null; a nullable or low-cardinality carrier is transparent --';
SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(-2000));
SELECT kqlBin(toIntervalSecond(7), materialize(toIntervalMillisecond(-2000)));
SELECT kqlBin(toNullable(toIntervalSecond(7)), toIntervalMillisecond(2000));
SELECT kqlBin(toLowCardinality(toIntervalSecond(7)), toIntervalMillisecond(2000));

SELECT '-- the largest mixed-kind operands whose nanosecond counts still fit in Int64 --';
-- The normalization multiplies before the sign of the bin is looked at, so these boundary cases
-- keep every product, and the floor below it, inside the Int64 tick range: 9223372036854ms is
-- 9223372036854000000ns and the floor by 1s is 9223372036000000000ns.
SELECT kqlBin(toIntervalMillisecond(9223372036854), toIntervalSecond(1));
-- the negative value divides exactly, so the floor does not step past the Int64 range
SELECT kqlBin(toIntervalMillisecond(-9223372036000), toIntervalSecond(1));
SELECT kqlBin(toIntervalSecond(9223372036), toIntervalMillisecond(1));
-- a bin size of the same magnitude, but negative, is null as any negative bin size is
SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(-9223372036854));

SELECT '-- the normalization is per row over a column of timespans --';
SELECT number, kqlBin(toIntervalSecond(number), toIntervalMillisecond(1500)) FROM numbers(5) ORDER BY number;
SELECT count(), sum(isNull(r)), max(r) FROM (SELECT kqlBin(toIntervalSecond(number), toIntervalMillisecond(1500)) AS r FROM numbers(5));

SELECT '-- differing kinds of which one has no fixed length are rejected --';
SELECT kqlBin(toIntervalMonth(2), toIntervalHour(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT kqlBin(toIntervalHour(1), toIntervalQuarter(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
