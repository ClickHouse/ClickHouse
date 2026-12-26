-- arrayAvg over Decimal elements keeps the fractional digits of the average, as avg does.

SELECT arrayAvg([toDecimal32(1, 0), toDecimal32(2, 0)]), arrayAvg([toDecimal32(0.01, 2), toDecimal32(0.02, 2)]), arrayAvg([toDecimal32(-1, 0), toDecimal32(-2, 0)]);
SELECT arrayAvg([toDecimal64(1, 3), toDecimal64(2, 3), toDecimal64(2, 3)]);
SELECT arrayAvg([toDecimal128(1, 0), toDecimal128(2, 0)]), arrayAvg([toDecimal256(1, 0), toDecimal256(2, 0)]), arrayAvg([toDecimal512(1, 0), toDecimal512(2, 0)]);
SELECT arrayAvg(x -> x, [toDecimal32(1, 0), toDecimal32(2, 0)]);

DROP TABLE IF EXISTS t_array_avg_decimal;
CREATE TABLE t_array_avg_decimal (id UInt8, a Array(Decimal64(2))) ENGINE = Memory;
INSERT INTO t_array_avg_decimal VALUES (1, [0.01, 0.02]), (2, []), (3, [1, 2, 4]), (4, [-0.01, -0.02, 0.01]);
SELECT id, arrayAvg(a), arrayAvg(a) = arrayReduce('avg', a) FROM t_array_avg_decimal WHERE notEmpty(a) ORDER BY id;
SELECT arrayAvg(a) FROM t_array_avg_decimal WHERE empty(a);
DROP TABLE t_array_avg_decimal;
