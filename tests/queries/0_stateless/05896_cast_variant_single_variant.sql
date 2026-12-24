-- A `Variant` column whose rows are all values of one variant is converted to the type of that variant.

SET allow_suspicious_variant_types = 1;

SELECT CAST(v, 'UInt64'), CAST(v, 'Nullable(UInt64)'), CAST(v, 'String'), toTypeName(CAST(v, 'String')) FROM (SELECT number::Variant(UInt64) AS v FROM numbers(3));
SELECT CAST(v, 'Float64'), CAST(v, 'Nullable(String)') FROM (SELECT if(number = 1, NULL, number::Variant(UInt64, String)) AS v FROM numbers(3));
SELECT accurateCastOrNull(v, 'UInt8') FROM (SELECT (number * 100)::Variant(UInt64) AS v FROM numbers(4));
SELECT CAST(v, 'Nullable(UInt64)') FROM (SELECT toString(number)::Variant(UInt64, String) AS v FROM numbers(3));
SELECT sum(v), finalizeAggregation(sumState(v)), finalizeAggregation(maxState(v)), sumMap(map('k', v)) FROM (SELECT number::Variant(UInt64) AS v FROM numbers(10000));
