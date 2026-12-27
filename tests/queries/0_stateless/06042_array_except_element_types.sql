-- arrayExcept picks a separate code path per concrete element column, so every supported
-- numeric width needs its own case. The asserted contract is the one documented for the
-- function (FunctionDocumentation block in src/Functions/array/arrayExcept.cpp, rendered in
-- docs/ru/reference/functions/regular-functions/array-functions.mdx#arrayExcept):
--   1. the order of `source` is preserved,
--   2. duplicates in `source` are preserved if they are not in `except`,
--   3. NULL is handled as a separate value.
-- Each case excludes the largest value of its element type, which only matches when the
-- comparison happens at the full width of that type, and prints the result type alongside,
-- so a result cannot look right while the element type is wrong.

SELECT arrayExcept([1, -3, 127, -3]::Array(Int8), [127]::Array(Int8)) AS r, toTypeName(r);
SELECT arrayExcept([1, -3, 32767, -3]::Array(Int16), [32767]::Array(Int16)) AS r, toTypeName(r);
SELECT arrayExcept([1, -3, 2147483647, -3]::Array(Int32), [2147483647]::Array(Int32)) AS r, toTypeName(r);
SELECT arrayExcept([1, -3, 9223372036854775807, -3]::Array(Int64), [9223372036854775807]::Array(Int64)) AS r, toTypeName(r);
SELECT arrayExcept([1, -3, 170141183460469231731687303715884105727, -3]::Array(Int128), [170141183460469231731687303715884105727]::Array(Int128)) AS r, toTypeName(r);
SELECT arrayExcept([1, -3, 57896044618658097711785492504343953926634992332820282019728792003956564819967, -3]::Array(Int256), [57896044618658097711785492504343953926634992332820282019728792003956564819967]::Array(Int256)) AS r, toTypeName(r);
SELECT arrayExcept([1, 3, 18446744073709551615, 3]::Array(UInt64), [18446744073709551615]::Array(UInt64)) AS r, toTypeName(r);
SELECT arrayExcept([1, 3, 340282366920938463463374607431768211455, 3]::Array(UInt128), [340282366920938463463374607431768211455]::Array(UInt128)) AS r, toTypeName(r);
SELECT arrayExcept([1, 3, 115792089237316195423570985008687907853269984665640564039457584007913129639935, 3]::Array(UInt256), [115792089237316195423570985008687907853269984665640564039457584007913129639935]::Array(UInt256)) AS r, toTypeName(r);

-- 1.5, -2.5, -2.25 and 3.5 are exact in both of these, so the values below are not rounded.
SELECT arrayExcept([1.5, -2.5, 3.5, -2.5]::Array(BFloat16), [3.5]::Array(BFloat16)) AS r, toTypeName(r);
SELECT arrayExcept([1.5, -2.25, 3.5, -2.25]::Array(Float32), [3.5]::Array(Float32)) AS r, toTypeName(r);

-- A different `except` array per row: the exclusion is applied row by row, not once.
SELECT number, arrayExcept(materialize([1, 2, 3, 2]::Array(Int8)), [number + 1]::Array(Int8)) AS r, toTypeName(r) FROM numbers(2) ORDER BY number;
SELECT number, arrayExcept(materialize([1, 2, 3, 2]::Array(UInt64)), [number + 1]::Array(UInt64)) AS r, toTypeName(r) FROM numbers(2) ORDER BY number;

-- Property 3 at Int8 width: NULL survives an `except` without NULL and is removed by one with NULL.
SELECT arrayExcept([1, NULL, 2, NULL]::Array(Nullable(Int8)), [2]::Array(Int8)) AS r, toTypeName(r);
SELECT arrayExcept([1, NULL, 2, NULL]::Array(Nullable(Int8)), [NULL, 2]::Array(Nullable(Int8))) AS r, toTypeName(r);
