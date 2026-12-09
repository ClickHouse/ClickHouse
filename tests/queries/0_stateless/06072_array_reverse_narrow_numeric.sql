-- `arrayReverse` returns an array of the same size as the argument, with the elements in reverse order;
-- see the `FunctionDocumentation` of `REGISTER_FUNCTION(ArrayReverse)` in `src/Functions/array/arrayReverse.cpp`.
-- The implementation selects a kernel per concrete column type, so every numeric width is its own path.
-- 00758 covers the `Decimal` widths and 05238 the 128- and 256-bit ones; these are the narrow widths left out.
-- `materialize` keeps the argument a full column, as in 05238.

SELECT arrayReverse(materialize(CAST([10, 20, 30], 'Array(UInt32)')));
SELECT arrayReverse(materialize(CAST([-1, 2, -3], 'Array(Int16)')));
SELECT arrayReverse(materialize(CAST([-100, 200, -300], 'Array(Int32)')));
SELECT arrayReverse(materialize(CAST([1.5, -2.5, 3.5], 'Array(Float32)')));

-- A `Nullable` element type is reversed by the kernel of the nested type and a second one for the null map.
-- The null sits off-centre, so the result differs if the null map is not reversed together with the values.
SELECT arrayReverse(materialize(CAST([4, NULL, 6, 7], 'Array(Nullable(Int32))')));
