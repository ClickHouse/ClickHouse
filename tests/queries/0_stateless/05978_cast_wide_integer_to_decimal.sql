-- `CAST` and `accurateCast*` from a 128-bit or 256-bit integer to a plain `Decimal` convert like `toDecimal*`.

SELECT CAST(toInt256(1) AS Decimal256(0)), CAST(toInt128(1) AS Decimal128(0)), CAST(toUInt128(1) AS Decimal(38, 0)), CAST(toUInt256(1) AS Decimal(76, 0));
SELECT CAST(toInt128(-123) AS Decimal32(2)), CAST(toUInt128(123) AS Decimal64(3)), CAST(toInt256(-123) AS Decimal128(4)), CAST(toUInt256(123) AS Decimal256(5));
SELECT toInt256(-7)::Decimal64(2), toUInt256(7)::Nullable(Decimal32(1)), toTypeName(toInt128(7)::Decimal(20, 3));

-- A non-constant column, a `Nullable` source and a NULL value.
SELECT CAST(materialize(toInt256(-42)) AS Decimal(76, 10)), CAST(materialize(toUInt128(42)) AS Nullable(Decimal(20, 2)));
SELECT CAST(materialize(toNullable(toInt128(7))) AS Nullable(Decimal64(1))), CAST(CAST(NULL AS Nullable(UInt256)) AS Nullable(Decimal32(0)));
SELECT CAST(toInt128(number) - 2 AS Decimal32(1)) FROM numbers(5);

-- A value that does not fit the target.
SELECT CAST(toUInt128(4294967296) AS Decimal32(0)); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(materialize(toInt256('1000000000000000000000000000000000000000')) AS Decimal128(0)); -- { serverError DECIMAL_OVERFLOW }

-- `accurateCast`, `accurateCastOrNull` and `accurateCastOrDefault`.
SELECT accurateCast(toInt256(-5), 'Decimal32(2)'), accurateCast(materialize(toUInt128(5)), 'Decimal256(10)');
SELECT accurateCast(toUInt128(4294967296), 'Decimal32(0)'); -- { serverError DECIMAL_OVERFLOW }
SELECT accurateCastOrNull(toInt256(1), 'Decimal(76, 0)'), accurateCastOrNull(toUInt128(4294967296), 'Decimal32(0)');
SELECT accurateCastOrNull(materialize(toInt256('1000000000000000000000000000000000000000')), 'Decimal128(0)');
SELECT accurateCastOrDefault(toInt256(1), 'Decimal(76, 0)'), accurateCastOrDefault(toUInt128(4294967296), 'Decimal32(0)');
