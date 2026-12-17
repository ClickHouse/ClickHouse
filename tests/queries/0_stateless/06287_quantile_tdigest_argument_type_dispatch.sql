-- quantileTDigest selects its implementation from the type of its argument
-- (createAggregateFunctionQuantile in src/AggregateFunctions/AggregateFunctionQuantileTDigest.cpp).
-- Expected behaviour, from the FunctionDocumentation block registered in that file: the argument is
-- one of (U)Int*, Float*, Date, DateTime; the result is Float32 for the numeric types, and "for Date
-- and DateTime inputs the output format matches the input format". An argument of any other type is
-- rejected with ILLEGAL_TYPE_OF_ARGUMENT.
--
-- One constant row per type, so the digest holds a single centroid and the quantile is that value
-- exactly, independent of row order (for larger inputs the docs call the result nondeterministic).
-- Every value is exactly representable in Float32, the type of a centroid mean (QuantileTDigest.h),
-- and, from UInt32 on, outside the range of the narrower types, so the printed value also shows that
-- the selected implementation keeps the whole argument range.

SELECT 'UInt8', quantileTDigest(toUInt8(255)) AS q, toTypeName(q);
SELECT 'UInt16', quantileTDigest(toUInt16(65535)) AS q, toTypeName(q);
SELECT 'UInt32', quantileTDigest(toUInt32(4000000000)) AS q, toTypeName(q);
SELECT 'UInt64', quantileTDigest(toUInt64(10000000000)) AS q, toTypeName(q);
SELECT 'Int8', quantileTDigest(toInt8(-128)) AS q, toTypeName(q);
SELECT 'Int16', quantileTDigest(toInt16(-32768)) AS q, toTypeName(q);
SELECT 'Int32', quantileTDigest(toInt32(-16777216)) AS q, toTypeName(q);
SELECT 'Int64', quantileTDigest(toInt64(-10000000000)) AS q, toTypeName(q);
SELECT 'Float32', quantileTDigest(toFloat32(1.5)) AS q, toTypeName(q);
SELECT 'Float64', quantileTDigest(toFloat64(0.25)) AS q, toTypeName(q);

-- Date and DateTime keep their own type instead of returning Float32. The timezone is pinned in the
-- argument, so the result does not depend on the session timezone. 2033-05-18 03:33:20 UTC is epoch
-- 2000000000, a multiple of 128 and therefore exact in a Float32 centroid; an arbitrary DateTime is
-- not, which is why 04327_quantile_tdigest_date_no_overflow asserts a range for DateTime.
SELECT 'Date', quantileTDigest(toDate('2026-12-15')) AS q, toTypeName(q);
SELECT 'DateTime', quantileTDigest(toDateTime('2033-05-18 03:33:20', 'UTC')) AS q, toTypeName(q);

-- String is not in the documented argument list, so the dispatch falls through to the throw.
SELECT quantileTDigest('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
