SELECT
    bitTest(bitShiftLeft(toUInt128(1), 64), 64) = 1,
    bitTest(bitShiftLeft(toUInt128(1), 127), toUInt64(127)) = 1,
    bitTest(bitShiftLeft(toUInt256(1), 128), 128) = 1,
    bitTest(bitShiftLeft(toUInt256(1), 255), toUInt64(255)) = 1,
    bitTest(toInt128(-1), 127) = 1,
    bitTest(toInt256(-1), 255) = 1,
    bitTest(toUInt256(1), toInt8(0)) = 1,
    bitTest(bitShiftLeft(toUInt256(1), 127), toInt8(127)) = 1;

SELECT
    bitTestAll(bitShiftLeft(toUInt128(3), 100), toUInt64(100), toUInt64(101)) = 1,
    bitTestAll(bitShiftLeft(toUInt256(3), 200), 200, 201) = 1,
    bitTestAll(toInt128(-1), 0, 127) = 1,
    bitTestAll(toInt256(-1), 0, 255) = 1,
    bitTestAny(bitShiftLeft(toUInt128(1), 127), 0, 127) = 1,
    bitTestAny(bitShiftLeft(toUInt256(1), 255), 0, toUInt64(255)) = 1,
    bitTestAny(toInt128(-1), 127) = 1,
    bitTestAny(toInt256(-1), 255) = 1;

SELECT bitTestAll(toInt64(-1), 63);

SELECT
    bitTest(toUInt128(0), 127),
    bitTest(bitShiftLeft(toUInt256(1), 200), 199),
    bitTestAll(bitShiftLeft(toUInt128(3), 100), 100, 102),
    bitTestAny(bitShiftLeft(toUInt256(1), 200), 199),
    bitTestAll(bitShiftLeft(toInt256(1), 255), 254, 255),
    bitTestAny(bitShiftLeft(toInt128(1), 127), 126);

SELECT
    countIf(bitTest(bitShiftLeft(toUInt128(1), number), number) = 1) = 128,
    countIf(bitTest(bitShiftLeft(toInt128(1), number), number) = 1) = 128
FROM numbers(128);

SELECT
    countIf(bitTestAll(bitShiftLeft(toUInt256(1), number), number) = 1) = 256,
    countIf(bitTestAll(bitShiftLeft(toInt256(1), number), number) = 1) = 256,
    countIf(bitTestAny(bitShiftLeft(toUInt256(1), number), number, 0) = 1) = 256,
    countIf(bitTestAny(bitShiftLeft(toInt256(1), number), number) = 1) = 256
FROM numbers(256);


-- 512-bit value support, including the highest bit and signed values.
SELECT
    bitTest(bitShiftLeft(toUInt512(1), 511), 511) = 1,
    bitTest(toInt512(-1), 511) = 1,
    bitTestAll(bitShiftLeft(toUInt512(3), 510), 510, 511) = 1,
    bitTestAll(toInt512(-1), 0, 511) = 1,
    bitTestAny(bitShiftLeft(toUInt512(1), 511), 0, 511) = 1,
    bitTestAny(toInt512(-1), 511) = 1;

-- Exercise non-constant bit positions across the full 512-bit range.
SELECT
    countIf(bitTest(bitShiftLeft(toUInt512(1), number), number) = 1) = 512,
    countIf(bitTest(bitShiftLeft(toInt512(1), number), number) = 1) = 512,
    countIf(bitTestAll(bitShiftLeft(toUInt512(1), number), number) = 1) = 512,
    countIf(bitTestAll(bitShiftLeft(toInt512(1), number), number) = 1) = 512,
    countIf(bitTestAny(bitShiftLeft(toUInt512(1), number), number) = 1) = 512,
    countIf(bitTestAny(bitShiftLeft(toInt512(1), number), number) = 1) = 512
FROM numbers(512);

SELECT bitTest(bitShiftLeft(toUInt128(1), 127), 128); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAll(bitShiftLeft(toUInt256(1), 255), 256); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAny(toInt256(-1), 256); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTest(toUInt256(1), bitShiftLeft(toUInt128(1), 64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTest(toUInt256(1), bitShiftLeft(toUInt256(1), 128)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTest(toUInt256(1), toInt128(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTest(toUInt256(1), toInt256(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTest(toUInt256(1), toInt8(-1)); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAll(toUInt128(1), number) FROM numbers(129); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAny(toUInt256(1), number) FROM numbers(257); -- { serverError PARAMETER_OUT_OF_BOUND }

-- Wide position types are rejected even when their values are valid.
SELECT bitTestAll(toUInt128(1), toUInt128(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAny(toUInt128(1), toUInt128(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAll(toUInt256(1), toUInt256(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAny(toUInt256(1), toUInt256(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Wide position types are rejected at the type-checking stage for high valid values too.
SELECT bitTestAll(bitShiftLeft(toUInt128(1), 127), toUInt128(127)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAny(bitShiftLeft(toUInt128(1), 127), toUInt128(127)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAll(bitShiftLeft(toUInt256(1), 255), toUInt256(255)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAny(bitShiftLeft(toUInt256(1), 255), toUInt256(255)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Position 512 is out of range, and 512-bit position argument types are unsupported.
SELECT bitTest(toUInt512(1), 512); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAll(toUInt512(1), 512); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAny(toInt512(-1), 512); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAll(toUInt512(1), toUInt512(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTestAny(toUInt512(1), toUInt512(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Unset bits of 512-bit values.
SELECT
    bitTest(toUInt512(0), 511),
    bitTest(bitShiftLeft(toUInt512(1), 400), 399),
    bitTestAll(bitShiftLeft(toUInt512(3), 400), 400, 402),
    bitTestAny(bitShiftLeft(toUInt512(1), 400), 399, 401),
    bitTestAll(bitShiftLeft(toInt512(1), 511), 510, 511),
    bitTestAny(bitShiftLeft(toInt512(1), 511), 510);

-- The positions of the set bits of a 512-bit value, as each of the functions sees them.
WITH bitShiftLeft(toUInt512(1), 511) + bitShiftLeft(toUInt512(1), 256) + bitShiftLeft(toUInt512(1), 64) + 1 AS x
SELECT
    arrayFilter(p -> bitTest(x, p), range(512)),
    arrayFilter(p -> bitTestAll(x, p), range(512)),
    arrayFilter(p -> bitTestAny(x, p), range(512)),
    arrayFilter(p -> NOT bitTest(toInt512(-2), p), range(512));

-- Every combination of constant and non-constant arguments, and positions of different types in one call.
SELECT
    sum(bitTest(bitShiftLeft(toUInt512(1), 300), number)),
    sum(bitTest(bitShiftLeft(toUInt512(1), number), 300)),
    sum(bitTest(bitShiftLeft(toUInt512(1), number), 511 - number)),
    sum(bitTestAll(bitShiftLeft(toUInt512(3), 300), number, 301)),
    sum(bitTestAll(bitShiftLeft(toUInt512(3), number), 300, 301)),
    sum(bitTestAny(bitShiftLeft(toUInt512(1), 300), number, 301)),
    sum(bitTestAny(bitShiftLeft(toUInt512(1), number), 300, 301)),
    sum(bitTestAll(bitNot(toUInt512(0)), toUInt8(number % 256), toUInt16(number), toUInt32(number), number)),
    sum(bitTestAny(toUInt512(0), toUInt8(number % 256), toUInt16(number), toUInt32(number), number))
FROM numbers(512);

-- `Nullable` 512-bit values.
SELECT bitTestAll(toNullable(toUInt512(5)), 0, 2), bitTestAny(CAST(NULL AS Nullable(Int512)), 0), bitTest(toNullable(toInt512(-1)), 511);

-- A non-constant position out of range, a negative position, and a 512-bit position of `bitTest`.
SELECT bitTest(toUInt512(1), number) FROM numbers(513); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAll(toUInt512(1), number) FROM numbers(513); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTestAny(materialize(toInt512(1)), number) FROM numbers(513); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTest(toInt512(-1), toInt8(-1)); -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT bitTest(toUInt512(1), toUInt512(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT bitTest(toUInt8(1), toInt512(0)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
