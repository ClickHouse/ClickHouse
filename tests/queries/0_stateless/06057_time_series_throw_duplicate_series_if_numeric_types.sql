-- timeSeriesThrowDuplicateSeriesIf(condition, group) takes any native number as the condition
-- (signature "(NativeNumber, UInt64) -> UInt8", getSignatureString() in
-- src/Functions/TimeSeries/timeSeriesThrowDuplicateSeriesIf.cpp) and returns 0 while the condition is
-- false ("If the `condition` is false the function returns `0`.", the FunctionDocumentation of the
-- function in the same file). findPositionOfNonZero() inspects the condition column per exact type,
-- so each of the ten native number types is checked here on its own.

SELECT 'UInt8', timeSeriesThrowDuplicateSeriesIf(materialize(toUInt8(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'UInt16', timeSeriesThrowDuplicateSeriesIf(materialize(toUInt16(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'UInt32', timeSeriesThrowDuplicateSeriesIf(materialize(toUInt32(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'UInt64', timeSeriesThrowDuplicateSeriesIf(materialize(toUInt64(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Int8', timeSeriesThrowDuplicateSeriesIf(materialize(toInt8(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Int16', timeSeriesThrowDuplicateSeriesIf(materialize(toInt16(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Int32', timeSeriesThrowDuplicateSeriesIf(materialize(toInt32(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Int64', timeSeriesThrowDuplicateSeriesIf(materialize(toInt64(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Float32', timeSeriesThrowDuplicateSeriesIf(materialize(toFloat32(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);
SELECT 'Float64', timeSeriesThrowDuplicateSeriesIf(materialize(toFloat64(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);

-- A non-zero condition is looked at for every type, not only for UInt8: the function then reports the
-- duplicate series of the group ("Checks the `condition` and if it's true throws an exception",
-- same FunctionDocumentation).

SELECT timeSeriesThrowDuplicateSeriesIf(materialize(toUInt16(1)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);  -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT timeSeriesThrowDuplicateSeriesIf(materialize(toInt32(-1)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);  -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- A number that is not a native number is none of those ten types and never reaches the dispatch:
-- checkArgumentTypes() rejects it while the return type is derived.

SELECT timeSeriesThrowDuplicateSeriesIf(materialize(toInt128(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);  -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT timeSeriesThrowDuplicateSeriesIf(materialize(toBFloat16(0)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);  -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT timeSeriesThrowDuplicateSeriesIf(materialize(toDecimal32(0, 1)), group)
FROM (SELECT timeSeriesTagsToGroup([('__name__', 'up')]) AS group);  -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
