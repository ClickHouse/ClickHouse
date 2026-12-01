-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- The parallel listing of a globbed S3 path (`s3_list_object_parallelism` > 1) starts with the request the serial
-- listing starts with: one page of the keys under the fixed prefix of the glob. If the whole listing fits in that
-- page, nothing else is requested. Otherwise a layout with a single populated branch would take one request per
-- level of "directories", one after another, where the serial listing takes one request.
-- If the page is truncated, it is the beginning of the listing, and only the keys after it are listed in parallel:
-- a flat listing of two pages takes two requests, as the serial one does. So does a listing of two pages with one
-- file per "directory": the first page shows that walking the "directories" would take a request for each of them.

-- The requests of the replicas are not the ones of the initial query.
SET parallel_replicas_for_cluster_engines = 0;
SET s3_truncate_on_insert = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=12/day=01/data.csv', format = CSV, structure = 'x UInt64') SELECT 7;

SELECT 'one page';

SELECT x FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_parallelism = 16, log_comment = '05978_one_page_parallel';

SELECT x FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_parallelism = 1, log_comment = '05978_one_page_serial';

-- A listing that does not fit in one page: the tree is walked after the first page.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=12/day=02/data.csv', format = CSV, structure = 'x UInt64') SELECT 8;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2026/month=11/day=30/data.csv', format = CSV, structure = 'x UInt64') SELECT 9;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2025/month=12/day=01/data.csv', format = CSV, structure = 'x UInt64') SELECT 10;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=2025/month=12/day=01/other.csv', format = CSV, structure = 'x UInt64') SELECT 100;

SELECT 'several pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_several_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/year=*/month=*/day=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_several_pages_serial';

-- A flat listing of two pages. The names share their first byte, so the keys after the first page cannot be
-- listed in parallel either.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a0.csv', format = CSV, structure = 'x UInt64') SELECT 1;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a1.csv', format = CSV, structure = 'x UInt64') SELECT 2;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/a2.csv', format = CSV, structure = 'x UInt64') SELECT 3;

SELECT 'two flat pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 16, log_comment = '05978_two_flat_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/flat/*.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 2, s3_list_object_parallelism = 1, log_comment = '05978_two_flat_pages_serial';

-- One file per "directory", two pages.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p={_partition_id}/data.csv', format = CSV, structure = 'x UInt64')
PARTITION BY x SELECT number + 10 AS x FROM numbers(12);

SELECT 'two sparse pages';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 9, s3_list_object_parallelism = 16, log_comment = '05978_two_sparse_pages_parallel';

SELECT count(), sum(x) FROM s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05978/sparse/p=*/data.csv', format = CSV, structure = 'x UInt64')
SETTINGS use_hive_partitioning = 0, s3_list_object_keys_size = 9, s3_list_object_parallelism = 1, log_comment = '05978_two_sparse_pages_serial';

SYSTEM FLUSH LOGS query_log;

SELECT 'list requests';

SELECT log_comment, ProfileEvents['S3ListObjects']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND (log_comment LIKE '05978_one_page_%' OR log_comment LIKE '05978_two_%_pages_%')
ORDER BY log_comment;
