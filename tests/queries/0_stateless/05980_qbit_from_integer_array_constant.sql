-- https://github.com/ClickHouse/ClickHouse/issues/136031: an array of integers converts to a floating-point QBit in VALUES and the values table function, like CAST does.

SELECT * FROM values('v QBit(BFloat16, 4)', [1, 2, 3, 4]);
SELECT * FROM values('v QBit(Float32, 4)', [1, 2, 3, 4]);
SELECT * FROM values('v QBit(Float64, 4)', [1, 2, 3, 4]);
SELECT * FROM values('v QBit(Float32, 4)', [-1, 2, -3, 4]);
SELECT * FROM values('v QBit(Float64, 4)', [-1, 2.5, 3, 4]);
SELECT * FROM values('v QBit(Float32, 16, 8)', [1, -2, 3, -4, 5, -6, 7, -8, 9, -10, 11, -12, 13, -14, 15, 16777217]);
SELECT * FROM values('v QBit(Float64, 3)', [18446744073709551615, -9223372036854775808, 0]);
SELECT * FROM values('v QBit(Int8, 4)', [1, -2, 3, 128]);
SELECT * FROM values('v QBit(Float32, 2)', ['a', 'b']); -- { serverError TYPE_MISMATCH }
SELECT * FROM values('v QBit(Float32, 2)', [toUInt128(7), toUInt128(16777217)]);
SELECT * FROM values('v QBit(BFloat16, 2)', [toInt128(-7), toInt128(3)]);
SELECT * FROM values('v QBit(Float64, 2)', [toUInt256(7), toUInt256(9)]);
SELECT * FROM values('v QBit(Int8, 2)', [toInt256(-7), toInt256(300)]);
SELECT * FROM values('v QBit(Float32, 2)', [toInt512(-7), toInt512(16777217)]);
SELECT * FROM values('v QBit(Float64, 2)', [toUInt512(7), toUInt512(9)]);
SELECT * FROM values('v QBit(Int8, 2)', [toUInt512(7), toUInt512(300)]);

SELECT (0, v) IN ((0, [16777217]), (1, [0])) FROM (SELECT materialize(CAST([16777216] AS QBit(Float32, 1))) AS v);
SELECT (0, v) IN ((0, [16777216]), (1, [0])) FROM (SELECT materialize(CAST([16777216] AS QBit(Float32, 1))) AS v);
SELECT (0, v) IN ((0, [257]), (1, [0])) FROM (SELECT materialize(CAST([256] AS QBit(BFloat16, 1))) AS v);
SELECT (0, v) IN ((0, [256]), (1, [0])) FROM (SELECT materialize(CAST([256] AS QBit(BFloat16, 1))) AS v);
SELECT (0, v) IN ((0, [toUInt128(256)]), (1, [toUInt128(0)])) FROM (SELECT materialize(CAST([0] AS QBit(Int8, 1))) AS v);
SELECT (0, v) IN ((0, [toInt256(256)]), (1, [toInt256(0)])) FROM (SELECT materialize(CAST([0] AS QBit(Int8, 1))) AS v);
SELECT (0, v) IN ((0, [toUInt128(5)]), (1, [toUInt128(0)])) FROM (SELECT materialize(CAST([5] AS QBit(Int8, 1))) AS v);
SELECT (0, v) IN ((0, [toInt512(256)]), (1, [toInt512(0)])) FROM (SELECT materialize(CAST([0] AS QBit(Int8, 1))) AS v);

SET input_format_values_deduce_templates_of_expressions = 0;

DROP TABLE IF EXISTS qbit_from_integers;
CREATE TABLE qbit_from_integers (id UInt32, v QBit(Float32, 4)) ENGINE = Memory;
INSERT INTO qbit_from_integers SELECT 1, CAST([1, 2, 3, 4] AS Array(Int16));
INSERT INTO qbit_from_integers VALUES (2, CAST([1, 2, 3, 4] AS Array(Int16)));
INSERT INTO qbit_from_integers VALUES (3, CAST([-1, 2, -3, 4] AS Array(Int64)));
INSERT INTO qbit_from_integers VALUES (4, CAST([1, 2, 3, 4] AS Array(UInt8)));
INSERT INTO qbit_from_integers VALUES (5, [bitShiftLeft(toUInt128(511), 119), 0, 0, 0]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT * FROM qbit_from_integers ORDER BY id;
DROP TABLE qbit_from_integers;
