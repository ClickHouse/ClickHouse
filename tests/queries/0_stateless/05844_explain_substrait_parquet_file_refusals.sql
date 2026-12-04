-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;
SET engine_file_truncate_on_insert = 1;
SET use_hive_partitioning = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05844.parquet') SELECT number::Int64 AS k, toNullable(number::Int64) AS n FROM numbers(3);
INSERT INTO FUNCTION file(currentDatabase() || '_05844_2.parquet') SELECT number::Int64 AS k FROM numbers(3);
INSERT INTO FUNCTION file(currentDatabase() || '_05844.parquet.gz') SELECT number::Int64 AS k FROM numbers(3);
INSERT INTO FUNCTION file(currentDatabase() || '_05844.csv') SELECT number::Int64 AS k FROM numbers(3);
INSERT INTO FUNCTION file(currentDatabase() || '_05844/h=7/data.parquet') SELECT number::Int64 AS k FROM numbers(3);

-- A file of another format.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844.csv', CSV, 'k Int64'); -- { serverError NOT_IMPLEMENTED }

-- Several files.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844{,_2}.parquet', Parquet, 'k Int64'); -- { serverError NOT_IMPLEMENTED }

-- A compressed file.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844.parquet.gz', Parquet, 'k Int64'); -- { serverError NOT_IMPLEMENTED }

-- A column that is not in the file.
EXPLAIN SUBSTRAIT SELECT k, _file FROM file(currentDatabase() || '_05844.parquet', Parquet, 'k Int64'); -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT m FROM file(currentDatabase() || '_05844.parquet', Parquet, 'k Int64, m Int64'); -- { serverError NOT_IMPLEMENTED }

-- A column that ClickHouse takes from the path of the file.
EXPLAIN SUBSTRAIT SELECT k, h FROM file(currentDatabase() || '_05844/h=7/data.parquet'); -- { serverError NOT_IMPLEMENTED }

-- A column that the file stores with another type. ClickHouse would cast it, or turn NULL into zero.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844.parquet', Parquet, 'k Int32'); -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT n FROM file(currentDatabase() || '_05844.parquet', Parquet, 'n Int64'); -- { serverError NOT_IMPLEMENTED }

-- A setting that returns nothing for an empty file.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844.parquet', Parquet, 'k Int64') SETTINGS engine_file_skip_empty_files = 1; -- { serverError NOT_IMPLEMENTED }

-- The same reads serialize when nothing stands in the way.
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k, n FROM file(currentDatabase() || '_05844.parquet', Parquet, 'k Int64, n Nullable(Int64)'));
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_05844/h=7/data.parquet'));
