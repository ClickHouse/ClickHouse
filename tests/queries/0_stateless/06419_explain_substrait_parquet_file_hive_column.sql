-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;
SET engine_file_truncate_on_insert = 1;
SET use_hive_partitioning = 1;

-- The file stores `h = 1`. ClickHouse returns the `h = 7` of the path, another engine would return what the file stores.
INSERT INTO FUNCTION file(currentDatabase() || '_06419/h=7/data.parquet') SELECT 1::Int64 AS k, 1::Int64 AS h;
SELECT k, h FROM file(currentDatabase() || '_06419/h=7/data.parquet');

EXPLAIN SUBSTRAIT SELECT k, h FROM file(currentDatabase() || '_06419/h=7/data.parquet'); -- { serverError NOT_IMPLEMENTED }
