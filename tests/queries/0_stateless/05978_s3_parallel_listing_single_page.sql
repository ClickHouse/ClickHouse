-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- The parallel listing of a globbed S3 path (`s3_list_object_parallelism` > 1) starts as the serial listing does:
-- with the first two pages of the keys under the fixed prefix of the glob. If the whole listing fits in them,
-- nothing else is requested, whatever the layout. Otherwise a layout with a single populated branch would take
-- one request per level of "directories", where the serial listing takes one or two requests.
-- If the listing does not end within these pages, they are its beginning, and only the keys after them are listed
-- in parallel: a flat listing of three pages takes three requests, as the serial one does.

-- The requests of the replicas are not the ones of the initial query.
SET parallel_replicas_for_cluster_engines = 0;
SET s3_truncate_on_insert = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=12/day=01/data.csv', format = CSV, structure = 'x UInt64') SELECT 7;

SELECT 'one page';

SELECT x FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_parallelism = 16, log_comment = '05978_one_page_parallel';

SELECT x FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_parallelism = 1, log_comment = '05978_one_page_serial';

-- A listing of three pages: the tree is walked after the first two.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=12/day=02/data.csv', format = CSV, structure = 'x UInt64') SELECT 8;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=11/day=30/data.csv', format = CSV, structure = 'x UInt64') SELECT 9;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2025/month=12/day=01/data.csv', format = CSV, structure = 'x UInt64') SELECT 10;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2025/month=12/day=01/other.csv', format = CSV, structure = 'x UInt64') SELECT 100;

SELECT 'several pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_several_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_several_pages_serial';

-- A flat listing of two pages.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a0.csv', format = CSV, structure = 'x UInt64') SELECT 1;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a1.csv', format = CSV, structure = 'x UInt64') SELECT 2;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a2.csv', format = CSV, structure = 'x UInt64') SELECT 3;

SELECT 'two flat pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_two_flat_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_two_flat_pages_serial';

-- One file per "directory", two pages: the walk would take a request for each of the "directories".
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p={_partition_id}/data.csv', format = CSV, structure = 'x UInt64')
PARTITION BY x SELECT number + 10 AS x FROM numbers(12);

SELECT 'two sparse pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 9, s3_list_object_parallelism = 16, log_comment = '05978_two_sparse_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 9, s3_list_object_parallelism = 1, log_comment = '05978_two_sparse_pages_serial';

-- Three files in the only branch of a deep layout, two pages.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/deep/year=2026/month=12/day=01/a{_partition_id}.csv', format = CSV, structure = 'x UInt64')
PARTITION BY x SELECT number AS x FROM numbers(3);

SELECT 'two deep pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/deep/year=*/month=*/day=*/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_two_deep_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/deep/year=*/month=*/day=*/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_two_deep_pages_serial';

-- A flat listing of three pages: the keys after the two serial pages are one more request.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat5/a{_partition_id}.csv', format = CSV, structure = 'x UInt64')
PARTITION BY x SELECT number AS x FROM numbers(5);

SELECT 'three flat pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat5/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_three_flat_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat5/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_three_flat_pages_serial';

SYSTEM FLUSH LOGS query_log;

SELECT 'list requests';

SELECT log_comment, ProfileEvents['S3ListObjects']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND (log_comment LIKE '05978_one_page_%' OR log_comment LIKE '05978_two_%_pages_%' OR log_comment LIKE '05978_three_%_pages_%')
ORDER BY log_comment;
