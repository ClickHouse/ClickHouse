-- Tags: no-fasttest
-- Tag no-fasttest: Parquet, S3, Azure
-- Random settings limits: optimize_move_to_prewhere=(1, 1); query_plan_remove_unused_columns=(1, 1)

-- An s3() / azureBlobStorage() read with a PREWHERE does not return the columns that only the PREWHERE uses.

SET s3_truncate_on_insert = 1, azure_truncate_on_insert = 1;
-- With parallel replicas `s3` and `azureBlobStorage` are read through their `-Cluster` storage, which rejects PREWHERE.
SET parallel_replicas_for_cluster_engines = 0;
-- `s != ''` and `length(s)` must read `s`, not only its sizes `s.size`.
SET optimize_functions_to_subcolumns = 0;

INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet', format = Parquet,
    structure = 'id UInt64, s String, u String, w UInt32, n Nullable(String), lc LowCardinality(String), arr Array(UInt32), t Tuple(a UInt32, b String), f UInt8')
SELECT number, if(number % 7 = 0, 'phrase' || toString(number), ''), 'http://x/' || toString(number), number % 1000,
    if(number % 3 = 0, NULL, toString(number % 5)), toString(number % 11), [number % 13, number % 17], (number % 19, toString(number)), number % 2
FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000;

INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_glob_1.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, if(number % 7 = 0, 'x', ''), number % 1000 FROM numbers(5000);
INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_glob_2.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, if(number % 5 = 0, 'x', ''), number % 1000 FROM numbers(5000);

-- No row of the first object matches.
INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_first_1.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, '', number % 1000 FROM numbers(5000);
INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_first_2.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, if(number % 5 = 0, 'x', ''), number % 1000 FROM numbers(5000);

INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_hive/key=1/data.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, if(number % 7 = 0, 'x', ''), number % 1000 FROM numbers(1000);
INSERT INTO FUNCTION s3(s3_conn, filename = '06322/' || currentDatabase() || '_hive/key=2/data.parquet', format = Parquet, structure = 'id UInt64, s String, w UInt32')
SELECT number, if(number % 5 = 0, 'x', ''), number % 1000 FROM numbers(1000);

INSERT INTO FUNCTION azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06322', currentDatabase() || '_06322/data.parquet', 'Parquet', 'auto', 'id UInt64, s String, u String, w UInt32')
SELECT number, if(number % 7 = 0, 'phrase' || toString(number), ''), 'http://x/' || toString(number), number % 1000
FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000;

-- Each EXPLAIN returns (PREWHERE present, PREWHERE-only column in a header).
SELECT 'moved WHERE', countIf(explain ILIKE '%Prewhere filter column%'), countIf(explain ILIKE '% s String')
FROM (EXPLAIN header = 1 SELECT id % 10 AS k, count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s != '' GROUP BY k
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1);

SELECT 'explicit PREWHERE', countIf(explain ILIKE '%Prewhere filter column%'), countIf(explain ILIKE '% u String')
FROM (EXPLAIN header = 1 SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE u != ''
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1);

SELECT 'bare PREWHERE', countIf(explain ILIKE '%Prewhere filter column%'), countIf(explain ILIKE '% f UInt8')
FROM (EXPLAIN header = 1 SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE f
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1);

SELECT 'used above', countIf(explain ILIKE '%Prewhere filter column%'), countIf(explain ILIKE '% s String') > 0
FROM (EXPLAIN header = 1 SELECT count(), sum(length(s)) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE s != ''
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1);

SELECT 'azure', countIf(explain ILIKE '%Prewhere filter column%'), countIf(explain ILIKE '% s String')
FROM (EXPLAIN header = 1 SELECT count(), sum(w) FROM azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06322', currentDatabase() || '_06322/data.parquet') WHERE s != ''
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1);

SELECT 'results';
SELECT id % 10 AS k, count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s != '' GROUP BY k ORDER BY k;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE u != '';
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE u != '' SETTINGS max_block_size = 1000;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE u = 'none';
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE id >= 25000;
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '_glob_{1,2}.parquet') WHERE s != '';
-- The read goes on to the second object.
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '_first_{1,2}.parquet') WHERE s != '' SETTINGS max_threads = 1;
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '_first_{1,2}.parquet') WHERE s != '' SETTINGS max_threads = 1;
SELECT count(), sum(length(s)) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s != '';
SELECT count(), sum(length(s)) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE s != '';
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE n = '2';
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE n IS NULL;
-- `n` leaves the output, but the format still returns it: `n.null` is extracted from it.
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE n IS NOT NULL AND n.null = 0;
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE lc = '3';
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE has(arr, 7);
SELECT count(), sum(length(t.b)) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE t.a = 7;
SELECT _file LIKE '%.parquet' AS f, count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s != '' GROUP BY f;
SELECT key, count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '_hive/key=*/data.parquet') WHERE s != '' GROUP BY key ORDER BY key
SETTINGS use_hive_partitioning = 1;
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '_hive/key=*/data.parquet') WHERE key = 2
SETTINGS use_hive_partitioning = 1;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') PREWHERE f;
SELECT count(), sum(w) FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE f;
SELECT f, count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE f GROUP BY f;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s != '' AND id % 3 = 1;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s = 'phrase7' SETTINGS optimize_move_to_prewhere = 0;
SELECT count() FROM s3(s3_conn, filename = '06322/' || currentDatabase() || '.parquet') WHERE s = 'phrase7' SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06322', currentDatabase() || '_06322/data.parquet') PREWHERE u != '';
SELECT count(), sum(w) FROM azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06322', currentDatabase() || '_06322/data.parquet') WHERE s != '';
