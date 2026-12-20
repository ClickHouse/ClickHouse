-- arrayProduct returns Float64 and multiplies in Float64, so an integer or Decimal product that does not fit
-- the type of the elements must not wrap or throw.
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

SELECT 'A zero product of integers is not negative';
SELECT arrayProduct(materialize([toInt64(-1), toInt64(0)]));
SELECT arrayProduct(materialize([toInt64(-1000000000000000000), toInt64(1000000000000000000), toInt64(0)]));
SELECT arrayProduct(materialize([toDecimal32(-1.5, 2), toDecimal32(0, 2)]));

SELECT 'Decimal product beyond the range of the decimal type';
SELECT arrayProduct([toDecimal128('100000000000000000000', 0), toDecimal128('100000000000000000000', 0)]);
SELECT arrayProduct(materialize([toDecimal64('100000000000000000', 0), toDecimal64('100000000000000000', 0), toDecimal64('100000000000000000', 0)]));
SELECT arrayProduct(x -> toDecimal128('100000000000000000000', 0), [1, 2]);

SELECT 'Decimal product with a scale beyond the maximum scale';
SELECT arrayProduct(materialize(arrayWithConstant(10, toDecimal32(1.5, 9))));
SELECT arrayProduct(x -> toDecimal32(1.5, 9), range(10));

SELECT 'Decimal product with a fractional part';
SELECT arrayProduct(materialize([toDecimal32(1.5, 1), toDecimal32(-2.25, 2), toDecimal32(0.5, 1)]));
SELECT arrayProduct(x -> toDecimal64(1.5, 4), [1, 2, 3]);
