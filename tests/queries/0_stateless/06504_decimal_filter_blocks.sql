-- `Decimal` and `DateTime64` columns are filtered with the same code as numbers of the same width.
-- The filters select runs, scattered rows, no rows, and rows after the last whole block of 64.
-- The columns of a `Memory` table are filtered into new columns, the columns that `MergeTree` reads are filtered in place.

DROP TABLE IF EXISTS t_decimal_filter_memory;
DROP TABLE IF EXISTS t_decimal_filter_mergetree;

CREATE TABLE t_decimal_filter_memory
(
    n Int64, d32 Decimal32(2), d64 Decimal64(2), d128 Decimal128(2), d256 Decimal256(2), t DateTime64(3, 'UTC')
)
ENGINE = Memory;

INSERT INTO t_decimal_filter_memory
SELECT number AS i, 5000000 - i * 9973, i * 71234567890123 - 40000000000000000, i, -i, fromUnixTimestamp64Milli(i * 1234567891, 'UTC')
FROM numbers(1000);

CREATE TABLE t_decimal_filter_mergetree ENGINE = MergeTree ORDER BY n AS SELECT * FROM t_decimal_filter_memory;

SELECT 'no rows';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE n % 1000 = 1001;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE n % 1000 = 1001;

SELECT 'every second';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE n % 2 = 0;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE n % 2 = 0;

SELECT 'every 20th';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE n % 20 = 0;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE n % 20 = 0;

SELECT 'scattered';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE sipHash64(n) % 10 < 7;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE sipHash64(n) % 10 < 7;

SELECT 'prefix and suffix';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE n < 100 OR n > 900;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE n < 100 OR n > 900;

SELECT 'tail';
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_memory WHERE n >= 995;
SELECT count(), sum(n), countIf(d32 != 5000000 - n * 9973 OR d64 != n * 71234567890123 - 40000000000000000 OR d128 != n OR d256 != -n OR toUnixTimestamp64Milli(t) != n * 1234567891)
FROM t_decimal_filter_mergetree PREWHERE n >= 995;

DROP TABLE t_decimal_filter_memory;
DROP TABLE t_decimal_filter_mergetree;
