-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;
SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06416.parquet') SELECT 256::Int64 AS k;

-- The file stores Int64. A hint with the type of the read does not hide the difference.
EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_06416.parquet', Parquet, 'k Int8') SETTINGS schema_inference_hints = 'k Int8'; -- { serverError NOT_IMPLEMENTED }

-- A hint with another type does not stand in the way of a read with the stored type.
SELECT count() > 0 FROM (EXPLAIN SUBSTRAIT SELECT k FROM file(currentDatabase() || '_06416.parquet', Parquet, 'k Int64') SETTINGS schema_inference_hints = 'k Int8');
