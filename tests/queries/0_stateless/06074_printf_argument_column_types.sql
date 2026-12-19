-- printf() picks the branch of its numeric / string dispatch from the concrete
-- type of each substitution argument (FunctionPrintf::Instruction::executeNonconstant
-- in src/Functions/printf.cpp). 03203_function_printf passes untyped literals
-- only, and those can be UInt8, UInt64, Int8, Int64, Float64 or String, so the
-- UInt16, UInt32, Int16, Int32, Float32 and FixedString arguments below are the
-- widths that no test formats yet.
-- Expected formatting is "similar to printf function in C++", see the
-- FunctionDocumentation block in src/Functions/printf.cpp.

-- Unsigned widths, each at its maximum.
SELECT printf('%u', materialize(toUInt8(255)));
SELECT printf('%u', materialize(toUInt16(65535)));
SELECT printf('%u', materialize(toUInt32(4294967295)));
SELECT printf('%u', materialize(toUInt64(18446744073709551615)));

-- Signed widths, each at its minimum.
SELECT printf('%d', materialize(toInt8(-128)));
SELECT printf('%d', materialize(toInt16(-32768)));
SELECT printf('%d', materialize(toInt32(-2147483648)));
SELECT printf('%d', materialize(toInt64(-9223372036854775808)));

-- Both float widths. 1.5 is exact in Float32 and in Float64, so the two
-- results have to agree.
SELECT printf('%.2f', materialize(toFloat32(1.5)));
SELECT printf('%.2f', materialize(toFloat64(1.5)));

-- %s takes a String and a FixedString of the same content to the same output.
SELECT printf('[%s]', materialize('ab'));
SELECT printf('[%s]', materialize(toFixedString('ab', 2)));

-- A column of several rows, so the substitution is formatted per row.
SELECT printf('%s=%d', toFixedString(concat('k', toString(number)), 2), toInt16(number))
FROM numbers(3) ORDER BY number;
