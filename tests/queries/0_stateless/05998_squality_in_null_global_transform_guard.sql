SELECT toInt64(84) GLOBAL IN (toInt64(63), CAST(NULL AS Nullable(Int64)))
SETTINGS in_null_as_unknown = 1, transform_null_in = 0; -- { serverError NOT_IMPLEMENTED }

SELECT toInt64(84) GLOBAL IN (toInt64(63), CAST(NULL AS Nullable(Int64)))
SETTINGS in_null_as_unknown = 1, transform_null_in = 1; -- { serverError NOT_IMPLEMENTED }

SELECT toInt64(84) GLOBAL NOT IN (toInt64(63), CAST(NULL AS Nullable(Int64)))
SETTINGS in_null_as_unknown = 1, transform_null_in = 0; -- { serverError NOT_IMPLEMENTED }

SELECT toInt64(84) GLOBAL NOT IN (toInt64(63), CAST(NULL AS Nullable(Int64)))
SETTINGS in_null_as_unknown = 1, transform_null_in = 1; -- { serverError NOT_IMPLEMENTED }
