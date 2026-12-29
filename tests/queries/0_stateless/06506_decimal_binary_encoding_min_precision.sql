-- The name `Decimal(P, S)` doesn't contain the underlying type, so a binary-encoded `Decimal` type
-- must use the underlying type that matches its precision.
-- A value of `Dynamic` in `RowBinary` is its binary-encoded type (type index, precision, scale) followed by the value.

-- The precision matches the underlying type.
SELECT dynamicType(d), d, byteSize(d) FROM format(RowBinary, 'd Dynamic', unhex('190902' || '64000000'));
SELECT dynamicType(d), d, byteSize(d) FROM format(RowBinary, 'd Dynamic', unhex('1A0A02' || '6400000000000000'));
SELECT dynamicType(d), d, byteSize(d) FROM format(RowBinary, 'd Dynamic', unhex('1B1302' || '64000000000000000000000000000000'));
SELECT dynamicType(d), d, byteSize(d) FROM format(RowBinary, 'd Dynamic', unhex('1C2702' || '6400000000000000000000000000000000000000000000000000000000000000'));

-- The precision fits a narrower underlying type: `Decimal64` with precision 9, `Decimal128` with precision 10 and 18,
-- `Decimal256` with precision 38, `Decimal512` with precision 76.
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1A0902' || '6400000000000000')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1B0A02' || '64000000000000000000000000000000')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1B1202' || '64000000000000000000000000000000')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1C2602' || '6400000000000000000000000000000000000000000000000000000000000000')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('3A4C02' || repeat('00', 64))); -- { serverError ARGUMENT_OUT_OF_BOUND }
