-- Hexadecimal floating-point coordinates of readWKTPoint (documentation of the function:
-- src/Functions/readWkt.cpp:288-299). What is accepted, and what happens at the edges of the
-- range, is specified by the comment above `parseHexadecimal` in src/Common/Geometry/WKT.cpp:209-216:
-- the result is the one that `strtod` of musl gives, which is what the Boost.Geometry reader of
-- the earlier implementation returned. Every accepted value below is the correctly rounded
-- (to the nearest, ties to even) Float64 of the same C99 hexadecimal literal.

-- The mantissa, the point and the binary exponent, in both letter cases and with both signs.
SELECT '0x1p0', readWKTPoint('POINT (0x1p0 0)').1;
SELECT '0x1.8p1', readWKTPoint('POINT (0x1.8p1 0)').1;
SELECT '0X1P2', readWKTPoint('POINT (0X1P2 0)').1;
SELECT '0x1p-1', readWKTPoint('POINT (0x1p-1 0)').1;
SELECT '+0x1p0', readWKTPoint('POINT (+0x1p0 0)').1;
SELECT '-0x1.8p1', readWKTPoint('POINT (-0x1.8p1 0)').1;

-- The exponent may be left out, and the first digit may already fill the mantissa.
SELECT '0x1', readWKTPoint('POINT (0x1 0)').1;
SELECT '0x8p0', readWKTPoint('POINT (0x8p0 0)').1;

-- Leading zeros before the point, after the point, and a number without an integer part.
SELECT '0x001p0', readWKTPoint('POINT (0x001p0 0)').1;
SELECT '0x.8p1', readWKTPoint('POINT (0x.8p1 0)').1;
SELECT '0x0.0000000000000000001p0', readWKTPoint('POINT (0x0.0000000000000000001p0 0)').1;

-- A zero mantissa keeps the sign of the number.
SELECT '0x0p0', readWKTPoint('POINT (0x0p0 0)').1;
SELECT '-0x0p0', readWKTPoint('POINT (-0x0p0 0)').1;

-- More mantissa digits than a Float64 holds. The last two are ties: the even neighbour wins,
-- so 0x1.fffffffffffff8p0 becomes 2 and 0x1.00000000000008p0 stays 1.
SELECT '0x1.0000000000000001p0', readWKTPoint('POINT (0x1.0000000000000001p0 0)').1;
SELECT '0x1.00000000000000000000000001p0', readWKTPoint('POINT (0x1.00000000000000000000000001p0 0)').1;
SELECT '0x12345678901234567890123456789p0', readWKTPoint('POINT (0x12345678901234567890123456789p0 0)').1;
SELECT '0x1.fffffffffffff8p0', readWKTPoint('POINT (0x1.fffffffffffff8p0 0)').1;
SELECT '0x1.00000000000008p0', readWKTPoint('POINT (0x1.00000000000008p0 0)').1;

-- The ends of the range of Float64: the largest finite number, the smallest normal number
-- (reached by rounding up), the smallest number that keeps all 53 bits, and subnormal numbers.
SELECT '0x1.fffffffffffffp1023', readWKTPoint('POINT (0x1.fffffffffffffp1023 0)').1;
SELECT '0x1.ffffffffffffffffp-1023', readWKTPoint('POINT (0x1.ffffffffffffffffp-1023 0)').1;
SELECT '0x1p-1043', readWKTPoint('POINT (0x1p-1043 0)').1;
SELECT '0x1p-1074', readWKTPoint('POINT (0x1p-1074 0)').1;
SELECT '0x1.1p-1075', readWKTPoint('POINT (0x1.1p-1075 0)').1;
SELECT '0x3p-1075', readWKTPoint('POINT (0x3p-1075 0)').1;

-- Out of the range (WKT.cpp:211-216): a number that is too large is the infinity, and a number
-- that is rounded to zero is a zero, unless it is a power of two (0x1p-1075 below).
SELECT '0x1p1024', readWKTPoint('POINT (0x1p1024 0)').1;
SELECT '0x1.8p-1076', readWKTPoint('POINT (0x1.8p-1076 0)').1;

-- Malformed numbers are rejected like any other coordinate that is not a number.
SELECT readWKTPoint('POINT (0xp0 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1.2.3p0 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1q0 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1p 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1p+ 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1pz 0)'); -- { serverError CANNOT_PARSE_TEXT }

-- The three range edges that WKT.cpp:211-216 names as rejected: an exponent far above the
-- range, an exponent far below it, and a power of two that is rounded to zero. A number that
-- ends with `e` is rejected too, although `e` is a hexadecimal digit (WKT.cpp:300-303).
SELECT readWKTPoint('POINT (0x1p99999999999999 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1p-5000 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1p-1075 0)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT (0x1e 0)'); -- { serverError CANNOT_PARSE_TEXT }
