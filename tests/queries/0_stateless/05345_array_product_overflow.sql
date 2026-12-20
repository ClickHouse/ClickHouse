-- arrayProduct returns Float64, so an integer product that does not fit the integer type must not wrap.
-- A Decimal product is exact, and throws if it overflows, like Decimal multiplication with `*`.
-- A lambda returning a constant is multiplied by a separate code path, so both paths are checked.

SELECT 'Integer product beyond the integer range';
SELECT arrayProduct([toInt64(1000000000000000000), toInt64(1000000000000000000)]);
SELECT arrayProduct([toInt64(-1000000000000000000), toInt64(1000000000000000000)]);
SELECT arrayProduct(materialize([toUInt64(4294967296), toUInt64(4294967296)]));
SELECT arrayProduct(materialize([toInt32(2000000000), toInt32(2000000000), toInt32(2000000000)]));
SELECT arrayProduct([toInt128('100000000000000000000'), toInt128('100000000000000000000')]);
SELECT arrayProduct(materialize([toUInt256(pow(2, 200)), toUInt256(pow(2, 200))]));
SELECT arrayProduct(x -> toInt64(1000000000000000000), [1, 2]);
SELECT arrayProduct(x -> toInt128('100000000000000000000'), [1, 2]);

SELECT 'Integer product within the integer range';
SELECT arrayProduct([toInt64(3037000499), toInt64(3037000499)]);
SELECT arrayProduct(materialize([toInt64(-3037000499), toInt64(3037000499)]));
SELECT arrayProduct(x -> toInt64(3037000499), [1, 2]);

SELECT 'A zero product of integers is zero, not negative zero or NaN';
SELECT arrayProduct(materialize([toInt64(-1), toInt64(0)]));
SELECT arrayProduct(materialize([toInt64(-1000000000000000000), toInt64(1000000000000000000), toInt64(0)]));
SELECT arrayProduct(arrayConcat(materialize(arrayWithConstant(18, toUInt64(1000000000000000000))), [toUInt64(0)]));
SELECT arrayProduct(arrayConcat([toUInt64(0)], materialize(arrayWithConstant(18, toUInt64(1000000000000000000)))));

SELECT 'Decimal product is exact';
SELECT arrayProduct(materialize([toDecimal32(1.1, 1), toDecimal32(1.1, 1)]));
SELECT arrayProduct(x -> toDecimal32(1.1, 1), [1, 2]);
SELECT arrayProduct(materialize([toDecimal64(0.1, 2), toDecimal64(0.2, 2), toDecimal64(0.3, 2)]));
SELECT arrayProduct(materialize([toDecimal512('1.1', 1), toDecimal512('1.1', 1)]));

SELECT 'Decimal product of large factors within the range of the decimal type';
SELECT arrayProduct(materialize([toDecimal128('100000000000000000000', 0), toDecimal128(3, 0)]));
SELECT arrayProduct(materialize([toDecimal128('-100000000000000000000', 0), toDecimal128(3, 0)]));
SELECT arrayProduct(x -> toDecimal128('10000000000000000000', 0), [1, 2]);
SELECT arrayProduct(materialize([toDecimal256('100000000000000000000000000000000000000000', 0), toDecimal256(-7, 0)]));

SELECT 'Decimal product beyond the range of the decimal type';
SELECT arrayProduct([toDecimal128('100000000000000000000', 0), toDecimal128('100000000000000000000', 0)]); -- { serverError DECIMAL_OVERFLOW }
SELECT arrayProduct(materialize([toDecimal64('100000000000000000', 0), toDecimal64('100000000000000000', 0), toDecimal64('100000000000000000', 0)])); -- { serverError DECIMAL_OVERFLOW }
SELECT arrayProduct(x -> toDecimal128('100000000000000000000', 0), [1, 2]); -- { serverError DECIMAL_OVERFLOW }
SELECT arrayProduct(materialize([toDecimal512('100000000000000000000000000000000000000000000000000000000000000000000000000000000', 0), toDecimal512('100000000000000000000000000000000000000000000000000000000000000000000000000000000', 0)])); -- { serverError DECIMAL_OVERFLOW }
