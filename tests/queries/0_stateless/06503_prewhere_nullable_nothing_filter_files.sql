-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds

-- https://github.com/ClickHouse/ClickHouse/issues/147541
-- The Parquet and Vortex readers apply `PREWHERE` themselves. A condition of type `Nullable(Nothing)` matches no rows.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06503.parquet') SELECT number AS id, toString(number) AS s FROM numbers(10);
SELECT count() FROM file(currentDatabase() || '_06503.parquet') PREWHERE s < materialize(NULL) SETTINGS input_format_parquet_filter_push_down = 0;
SELECT count() FROM file(currentDatabase() || '_06503.parquet') PREWHERE isNull(s < materialize(NULL)) SETTINGS input_format_parquet_filter_push_down = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_06503.vortex') SELECT number AS id, toString(number) AS s FROM numbers(10);
SELECT count() FROM file(currentDatabase() || '_06503.vortex') PREWHERE s < materialize(NULL);
SELECT count() FROM file(currentDatabase() || '_06503.vortex') PREWHERE s < materialize(NULL) OR id = 1;
