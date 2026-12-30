-- Conversions of columns of `DateTime64` and `Time64` to decimals: a larger, the same and a smaller scale,
-- negative values, and an overflow of the range or of the multiplication with `CAST`, `accurateCast` and
-- `accurateCastOrNull`.

SET enable_time_time64_type = 1;

DROP TABLE IF EXISTS t_dt64_to_decimal;
CREATE TABLE t_dt64_to_decimal (dt DateTime64(3, 'UTC'), t Time64(3)) ENGINE = Memory;
INSERT INTO t_dt64_to_decimal
    SELECT fromUnixTimestamp64Milli(toInt64(number * 1000000007 - 2000000001), 'UTC'),
        toTime64(toDecimal64(number * 1000003 - 2000001, 3) / 1000, 3)
    FROM numbers(5);

SELECT dt, CAST(dt AS Decimal32(2)), CAST(dt AS Decimal64(3)), CAST(dt AS Decimal128(20)), CAST(dt AS Decimal256(30))
FROM t_dt64_to_decimal ORDER BY dt;

SELECT t, CAST(t AS Decimal32(2)), CAST(t AS Decimal64(3)), CAST(t AS Decimal128(20)), CAST(t AS Decimal256(30))
FROM t_dt64_to_decimal ORDER BY t;

SELECT accurateCastOrNull(dt, 'Decimal32(4)'), accurateCastOrNull(t, 'Decimal32(7)') FROM t_dt64_to_decimal ORDER BY dt;

SELECT accurateCastOrNull(dt, 'Decimal128(38)'), accurateCastOrNull(t, 'Decimal128(38)') FROM t_dt64_to_decimal ORDER BY dt;

SELECT CAST(dt AS Decimal32(4)) FROM t_dt64_to_decimal; -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(dt AS Decimal128(38)) FROM t_dt64_to_decimal; -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(t AS Decimal128(38)) FROM t_dt64_to_decimal; -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(t AS Decimal32(7)) FROM t_dt64_to_decimal; -- { serverError DECIMAL_OVERFLOW }
SELECT accurateCast(dt, 'Decimal32(4)') FROM t_dt64_to_decimal; -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(t, 'Decimal32(7)') FROM t_dt64_to_decimal; -- { serverError CANNOT_CONVERT_TYPE }

DROP TABLE t_dt64_to_decimal;
