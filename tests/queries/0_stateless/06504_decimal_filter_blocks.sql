-- `Decimal` and `DateTime64` columns are filtered with the same code as numbers of the same width.
-- The filters select runs, scattered rows, and rows after the last whole block of 64.

DROP TABLE IF EXISTS t_decimal_filter;
CREATE TABLE t_decimal_filter
(
    n UInt64, d32 Decimal32(2), d64 Decimal64(2), d128 Decimal128(2), d256 Decimal256(2), t DateTime64(3, 'UTC')
)
ENGINE = Memory;

INSERT INTO t_decimal_filter SELECT number, number, number, number, number, fromUnixTimestamp64Milli(number, 'UTC') FROM numbers(1000);

SELECT
    f,
    count(),
    countIf(d32 != n OR d64 != n OR d128 != n OR d256 != n OR toUnixTimestamp64Milli(t) != n) AS wrong,
    sum(n) = sum(d32) AND sum(n) = sum(d64) AND sum(n) = sum(d128) AND sum(n) = sum(d256) AS sums_match
FROM
(
    SELECT 'none' AS f, * FROM t_decimal_filter WHERE n > 5000
    UNION ALL SELECT 'every second', * FROM t_decimal_filter WHERE n % 2 = 0
    UNION ALL SELECT 'every 20th', * FROM t_decimal_filter WHERE n % 20 = 0
    UNION ALL SELECT 'scattered', * FROM t_decimal_filter WHERE sipHash64(n) % 10 < 7
    UNION ALL SELECT 'prefix and suffix', * FROM t_decimal_filter WHERE n < 100 OR n > 900
    UNION ALL SELECT 'tail', * FROM t_decimal_filter WHERE n >= 995
)
GROUP BY f
ORDER BY f;

DROP TABLE t_decimal_filter;
