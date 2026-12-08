-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- With `input_format_allow_seeks = 0`, a Parquet file is read sequentially, so its footer is not read by ranges at
-- planning for an estimate either: for a source without random access, such as an HTTP response without
-- `Content-Length`, that failed the query with `UNKNOWN_FILE_SIZE`.

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET use_parquet_metadata_statistics = 1;
SET s3_truncate_on_insert = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet, structure = 'k Int64')
SELECT number % 10 FROM numbers(100);

SELECT 'With seeks: the rows of the file';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Left: rows estimated ([^\n]+)')
FROM
(
    EXPLAIN SELECT count()
    FROM s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS a
    JOIN s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS b ON a.k = b.k
    SETTINGS input_format_allow_seeks = 1
);

SELECT 'Without seeks: no estimate';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Left: rows estimated ([^\n]+)')
FROM
(
    EXPLAIN SELECT count()
    FROM s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS a
    JOIN s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS b ON a.k = b.k
    SETTINGS input_format_allow_seeks = 0
);

SELECT count()
FROM s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS a
JOIN s3(s3_conn, filename = currentDatabase() || '/06065/data.parquet', format = Parquet) AS b ON a.k = b.k
SETTINGS input_format_allow_seeks = 0;
