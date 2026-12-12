SELECT isNull(toNullable(toUInt8(2)) IN (SELECT CAST(NULL AS Nullable(UInt8))))
SETTINGS in_null_as_unknown = 1, rewrite_in_to_join = 1;

SELECT isNull(toNullable(toUInt8(2)) NOT IN (SELECT CAST(NULL AS Nullable(UInt8))))
SETTINGS in_null_as_unknown = 1, rewrite_in_to_join = 1;

SELECT count() FROM numbers(1)
WHERE toNullable(toUInt8(2)) IN (SELECT CAST(NULL AS Nullable(UInt8)))
SETTINGS in_null_as_unknown = 1, rewrite_in_to_join = 1;
