-- `arraySlice` on a `QBit` accepts any integer type for the offset and the length, including wide integers.
-- In-range values behave like the same `Int64` values; values outside the `Int64` range are rejected.

SELECT 'Offset';
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt128(2));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toUInt128(2));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt256(2));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toUInt256(2));
SELECT toTypeName(arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt128(2)));

SELECT 'Negative offset';
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt128(-1));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt256(-2));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt128('-9223372036854775808'));

SELECT 'Length';
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), 1, toInt128(2));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt256(-3), toUInt256(1));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toUInt128(1), toInt128(-1));

SELECT 'Narrow integer types and Bool';
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt8(-1));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toUInt16(2), toInt32(1));
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), true);

SELECT 'Table column';
DROP TABLE IF EXISTS qbit_wide_slice;
CREATE TABLE qbit_wide_slice (id UInt32, vec QBit(Float32, 3)) ENGINE = Memory;
INSERT INTO qbit_wide_slice VALUES (1, [1, 2, 3]), (2, [4, 5, 6]);
SELECT id, arraySlice(vec, toInt128(2), toUInt256(1)) FROM qbit_wide_slice ORDER BY id;
DROP TABLE qbit_wide_slice;

SELECT 'Out of the Int64 range';
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt128('9223372036854775808')); -- { serverError BAD_ARGUMENTS }
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), toInt256('-9223372036854775809')); -- { serverError BAD_ARGUMENTS }
SELECT arraySlice(CAST([1., 2., 3.] AS QBit(Float32, 3)), 1, toUInt256('18446744073709551616')); -- { serverError BAD_ARGUMENTS }
