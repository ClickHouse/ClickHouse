-- Source type dispatch of runningDifference and of
-- runningDifferenceStartingWithFirstValue (src/Functions/runningDifference.h,
-- dispatchForSourceType) for the widths that the other tests of these two
-- functions never pass: UInt512, Int8, Int16, Int32, Int512, Float32, Float64.
-- Expected behaviour: the FunctionDocumentation in
-- src/Functions/runningDifference.cpp, "Calculates the difference between two
-- consecutive row values in the data block. Returns 0 for the first row, and
-- for subsequent rows the difference to the previous row";
-- runningDifferenceStartingWithFirstValue returns the first value itself for
-- the first row instead of 0. The result type is the type of the subtraction
-- of the argument type with itself, so none of the deltas below overflows.
-- The source is one row, so arrayJoin produces a single block and the function
-- is not reset in the middle of a list.

SET allow_deprecated_error_prone_window_functions = 1;

SELECT 'UInt512', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([3, 4, 9, 14]::Array(UInt512)) AS x));

SELECT 'Int8', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 127]::Array(Int8)) AS x));

SELECT 'Int16', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 32767]::Array(Int16)) AS x));

SELECT 'Int32', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 2147483647]::Array(Int32)) AS x));

SELECT 'Int512', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 10]::Array(Int512)) AS x));

SELECT 'Float32', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([1.5, 0.25, -2.5]::Array(Float32)) AS x));

SELECT 'Float64', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifference(x) AS d FROM (SELECT arrayJoin([1.5, 0.25, -2.5]::Array(Float64)) AS x));

-- The same lists, with the first value kept instead of 0.

SELECT 'UInt512', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([3, 4, 9, 14]::Array(UInt512)) AS x));

SELECT 'Int8', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 127]::Array(Int8)) AS x));

SELECT 'Int16', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 32767]::Array(Int16)) AS x));

SELECT 'Int32', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 2147483647]::Array(Int32)) AS x));

SELECT 'Int512', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([-5, 1, -5, 10]::Array(Int512)) AS x));

SELECT 'Float32', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([1.5, 0.25, -2.5]::Array(Float32)) AS x));

SELECT 'Float64', toTypeName(any(d)), groupArray(d)
FROM (SELECT runningDifferenceStartingWithFirstValue(x) AS d FROM (SELECT arrayJoin([1.5, 0.25, -2.5]::Array(Float64)) AS x));
