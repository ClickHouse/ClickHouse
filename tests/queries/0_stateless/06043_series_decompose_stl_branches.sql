-- `seriesDecomposeSTL(series, period)` returns four arrays (seasonal, trend, residue and
-- baseline = seasonal + trend) for a series of any of (U)Int8/16/32/64, Float32 or Float64 and for a
-- period of any of UInt8/16/32/64. That is the FunctionDocumentation block of
-- src/Functions/seriesDecomposeSTL.cpp. The existing tests pass a Float64 series with a UInt8, UInt32
-- or UInt64 period, and either both arguments constant or both of them a column. Here the series stays
-- constant while the period does not, so the function receives the constant column itself instead of
-- the value inside it, the period is UInt16, and the series runs through every element type.
-- The raw Float32 digits of a loess fit are not asserted; the two documented identities are:
-- baseline[i] = seasonal[i] + trend[i], and series[i] = seasonal[i] + trend[i] + residue[i].
-- Every row prints the element type of the series, the number of result arrays, their lengths and the
-- two identities.

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(UInt8), materialize(3::UInt16)) AS r
SELECT 'UInt8', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(UInt16), materialize(3::UInt16)) AS r
SELECT 'UInt16', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(UInt32), materialize(3::UInt16)) AS r
SELECT 'UInt32', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(UInt64), materialize(3::UInt16)) AS r
SELECT 'UInt64', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Int8), materialize(3::UInt16)) AS r
SELECT 'Int8', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Int16), materialize(3::UInt16)) AS r
SELECT 'Int16', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Int32), materialize(3::UInt16)) AS r
SELECT 'Int32', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Int64), materialize(3::UInt16)) AS r
SELECT 'Int64', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Float32), materialize(3::UInt16)) AS r
SELECT 'Float32', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

WITH [10, 20, 40, 10, 20, 40, 10, 20, 40, 10, 20, 40] AS s,
     seriesDecomposeSTL(s::Array(Float64), materialize(3::UInt16)) AS r
SELECT 'Float64', length(r), arrayMap(x -> length(x), r),
       arrayAll(i -> abs((r[1][i] + r[2][i]) - r[4][i]) < 0.001, range(1, 13)),
       arrayAll(i -> abs((r[1][i] + r[2][i] + r[3][i]) - s[i]) < 0.01, range(1, 13));

-- A series of a type that the function does not decompose passes the signature check and is refused
-- inside the function, after every element type was tried.
SELECT seriesDecomposeSTL(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'], materialize(2::UInt16)); -- { serverError ILLEGAL_COLUMN }
