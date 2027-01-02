-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- The estimate of a read of plain Parquet files from their footers (`use_parquet_metadata_statistics`) takes the number
-- of distinct values of a row group from `statistics.distinct_count` of its column chunk when it is set, without reading
-- the dictionary page, and also for a column chunk that is not dictionary-encoded. The file was written by `pyarrow`
-- with `use_dictionary=False`: 20000 rows in 4 row groups, `k` is `PLAIN`-encoded with 500 values in random order in
-- every row group, and its footer was patched to set `distinct_count = 500` in the statistics of the `k` column chunks.
-- Without it, a column that is not dictionary-encoded gets no number of distinct values.

SET use_statistics = 1;
SET use_parquet_metadata_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0; -- Pinned because the test asserts on the estimates

SELECT 'The column is PLAIN-encoded with distinct_count';
SELECT tupleElement(c, 'encodings')
FROM (SELECT arrayJoin(columns) AS c FROM s3(s3_conn, filename = '06427_plain_with_distinct_count.parquet', format = ParquetMetadata))
WHERE tupleElement(c, 'name') = 'k';
SELECT DISTINCT tupleElement(c, 'statistics').distinct_count
FROM (SELECT arrayJoin(arrayJoin(row_groups).columns) AS c
    FROM s3(s3_conn, filename = '06427_plain_with_distinct_count.parquet', format = ParquetMetadata))
WHERE tupleElement(c, 'name') = 'k';

SELECT count(), uniqExact(k) FROM s3(s3_conn, filename = '06427_plain_with_distinct_count.parquet', format = Parquet, structure = 'id Int64, k Int64');

SELECT 'The number of distinct values from distinct_count';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM s3(s3_conn, filename = '06427_plain_with_distinct_count.parquet', format = Parquet, structure = 'id Int64, k Int64') AS a
JOIN s3(s3_conn, filename = '06427_plain_with_distinct_count.parquet', format = Parquet, structure = 'id Int64, k Int64') AS b ON a.k = b.k);

-- The same footer is available to `url` when the server supports range requests.
SET http_make_head_request = 1, input_format_allow_seeks = 1, use_hash_table_stats_for_join_reordering = 0;
SELECT extract(plan, 'Left: rows estimated ([^\n]+)'),
    round(1 / toFloat64OrZero(extract(plan, 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM
(
    SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM
    (
        EXPLAIN SELECT count()
        FROM url('http://localhost:11111/test/06427_plain_with_distinct_count.parquet', Parquet, 'id Int64, k Int64') AS a
        JOIN url('http://localhost:11111/test/06427_plain_with_distinct_count.parquet', Parquet, 'id Int64, k Int64') AS b ON a.k = b.k
    )
);
