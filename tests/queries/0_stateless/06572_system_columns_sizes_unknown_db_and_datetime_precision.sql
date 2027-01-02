-- system.columns must stay queryable for a Merge table whose source database does not exist:
-- the column sizes are a best-effort introspection, so StorageMerge::tryGetColumnSizes swallows
-- UNKNOWN_DATABASE and reports no sizes instead of failing the query
-- (src/Storages/StorageMerge.cpp, see the comment at the catch block).
-- Also checks datetime_precision, documented as "Decimal precision of DateTime64 data type.
-- For other data types, the NULL value is returned."
-- (docs/reference/system-tables/columns.mdx).

DROP TABLE IF EXISTS merge_missing_db;
DROP TABLE IF EXISTS dt_precision;

CREATE TABLE merge_missing_db (x UInt64, d DateTime64(3))
ENGINE = Merge('db_does_not_exist_06572', '.*');

-- data_uncompressed_bytes alone: the sizes are requested without data_compressed_bytes.
SELECT name FROM system.columns
WHERE database = currentDatabase() AND table = 'merge_missing_db' AND data_uncompressed_bytes = 0
ORDER BY name;

-- marks_bytes alone.
SELECT name FROM system.columns
WHERE database = currentDatabase() AND table = 'merge_missing_db' AND marks_bytes = 0
ORDER BY name;

DROP TABLE merge_missing_db;

CREATE TABLE dt_precision (n UInt32, d64 DateTime64(3), d64n Nullable(DateTime64(6)))
ENGINE = MergeTree ORDER BY n;

SELECT name, datetime_precision FROM system.columns
WHERE database = currentDatabase() AND table = 'dt_precision'
ORDER BY name;

DROP TABLE dt_precision;
