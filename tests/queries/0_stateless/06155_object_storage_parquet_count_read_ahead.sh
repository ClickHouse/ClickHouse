#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

# `count()`, `min` / `max` from statistics and filters over Parquet objects in object storage read the footers of several next files ahead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Few client calls and few columns: they cost the most in sanitizer builds. The footer has the min and max of a String,
# at most 4096 bytes of each, so long strings make it long. It has none of a longer FixedString.
PLAIN="output_format_parquet_write_page_index = 0, output_format_parquet_write_bloom_filter = 0, output_format_parquet_max_dictionary_size = 0, output_format_parquet_compression_method = 'none'"
QUERY="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/bad/0.parquet', format = Parquet) SELECT number AS x FROM numbers(100);
INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/bad/1.parquet', format = RawBLOB) SELECT 'not a parquet file';"
for i in $(seq 0 9); do
    QUERY+="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/count/${i}.parquet', format = Parquet) SELECT number AS x FROM numbers(100 + ${i});"
done
for i in 0 1 2 3 4; do
    ext=$([ $((i % 2)) -eq 0 ] && echo parquet || echo parquet.zst)
    QUERY+="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/mixed/${i}.${ext}', format = Parquet) SELECT number AS x FROM numbers(10 + ${i});"
done
# 16 files of 300 KB with 73 KB footers.
for i in $(seq 0 15); do
    QUERY+="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/wide/${i}.parquet', format = Parquet) SELECT repeat('a', 3600) AS s, toFixedString(repeat('b', 5000), 5000) AS p FROM numbers(10) SETTINGS output_format_parquet_row_group_size = 1, ${PLAIN};"
done
# The first file has a 440 KB footer, the next 12 have 500 KB of data and tiny footers.
QUERY+="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/outlier/0.parquet', format = Parquet) SELECT repeat('a', 4000) AS s FROM numbers(55) SETTINGS output_format_parquet_row_group_size = 1, ${PLAIN};"
for i in $(seq 1 12); do
    QUERY+="INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/outlier/${i}.parquet', format = Parquet) SELECT toFixedString(repeat('b', 5000), 5000) AS s FROM numbers(100) SETTINGS ${PLAIN};"
done
${CLICKHOUSE_CLIENT} --query "$QUERY"

COUNT="use_cache_for_count_from_files = 0, use_parquet_metadata_cache = 0, optimize_count_from_files = 1, optimize_trivial_count_query = 1"

# count() reads the row counts of several next files ahead, in any order.
QUERY="SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') SETTINGS ${COUNT}, max_threads = 1;
SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') SETTINGS ${COUNT}, max_threads = 3;
SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') SETTINGS use_cache_for_count_from_files = 0, use_parquet_metadata_cache = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1, max_threads = 1;"
# The filters prune all files / six of the ten files.
QUERY+="SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') WHERE x > 1000 SETTINGS ${COUNT}, max_threads = 3;
SELECT count(), sum(x) FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') WHERE x > 104 SETTINGS ${COUNT}, max_threads = 3;
SELECT min(x), max(x) FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') SETTINGS ${COUNT}, max_threads = 1;"
# One stream with a filter keeps the order of the files.
QUERY+="SELECT groupArray(_file) = arraySort(groupArray(_file)) FROM (SELECT _file FROM s3(s3_conn, filename = '${DIR}/count/*.parquet') WHERE x = 5)
SETTINGS ${COUNT}, max_threads = 1, input_format_parquet_preserve_order = 1, enable_parallel_replicas = 0;"
# Fewer files than readers ahead: a reader that found no file does not end the read.
for _ in 1 2 3 4 5; do
    QUERY+="SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/{0,1}.parquet') SETTINGS ${COUNT}, max_threads = 1;"
done
${CLICKHOUSE_CLIENT} --query "$QUERY"

# An error in a file read ahead names the file.
ERROR=$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/bad/*.parquet') SETTINGS ${COUNT}, max_threads = 1" 2>&1)
grep -o -m1 "INCORRECT_DATA" <<< "$ERROR"
grep -c -m1 "bad/1.parquet" <<< "$ERROR"
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM s3(s3_conn, filename = '${DIR}/bad/*.parquet') SETTINGS max_threads = 1, use_parquet_metadata_cache = 1" 2>&1 | grep -c -m1 "bad/1.parquet"

# Objects this small are otherwise read whole by `remote_filesystem_read_prefetch`.
READ="${COUNT}, max_threads = 1, remote_filesystem_read_prefetch = 0, use_page_cache_for_object_storage = 0, enable_parallel_replicas = 0, table_engine_read_through_distributed_cache = 0"
${CLICKHOUSE_CLIENT} --query "
-- count() of a glob that also matches compressed files, and of its uncompressed part.
SELECT count() FROM s3(s3_conn, filename = '${DIR}/mixed/*', format = Parquet) SETTINGS ${COUNT}, max_threads = 1;
SELECT count() FROM s3(s3_conn, filename = '${DIR}/mixed/*.parquet') SETTINGS ${COUNT}, max_threads = 1;

-- Once a footer is read, the row counts read ahead take one request per file and read about as much as the footer.
-- Only the (at most 4) readers ahead that started before it take two requests, so 16 to 20 requests and about
-- 1.2 MB; a fixed 64 KiB tail takes 31 requests, a 128 KiB one reads 2 MB.
SELECT count() FROM s3(s3_conn, filename = '${DIR}/wide/*.parquet', structure = 's String') SETTINGS ${READ}, log_comment = '${DIR}_wide';

-- After the outlier, the tails read ahead stay at the 128 KiB that is read without reading ahead, so about 1.7 MB
-- in all, where 440 KB tails would read 4.2 MB.
SELECT count() FROM s3(s3_conn, filename = '${DIR}/outlier/*.parquet', structure = 's String') SETTINGS ${READ}, log_comment = '${DIR}_outlier';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['S3GetObject'] BETWEEN 16 AND 23, ProfileEvents['ReadBufferFromS3Bytes'] < 1600000 FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '${DIR}_wide' AND type = 'QueryFinish';
SELECT ProfileEvents['ReadBufferFromS3Bytes'] < 2500000 FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '${DIR}_outlier' AND type = 'QueryFinish';
"
