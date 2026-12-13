#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

# `count()` over Parquet objects in object storage reads the row counts of several next files ahead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/bad/0.parquet', format = Parquet) SELECT number AS x FROM numbers(100)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/bad/1.parquet', format = RawBLOB) SELECT 'not a parquet file'"
for i in $(seq 0 9); do
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/count/${i}.parquet', format = Parquet) SELECT number AS x FROM numbers(100 + ${i})"
done
for i in 0 1 2 3 4; do
    ext=$([ $((i % 2)) -eq 0 ] && echo parquet || echo parquet.zst)
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/mixed/${i}.${ext}', format = Parquet) SELECT number AS x FROM numbers(10 + ${i})"
done

# count() reads the row counts of several next files ahead, in any order.
COUNT="--use_cache_for_count_from_files 0 --use_parquet_metadata_cache 0 --optimize_count_from_files 1 --optimize_trivial_count_query 1"
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet')"
${CLICKHOUSE_CLIENT} $COUNT --max_threads 3 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet')"
${CLICKHOUSE_CLIENT} --use_cache_for_count_from_files 0 --use_parquet_metadata_cache 1 --optimize_count_from_files 1 --optimize_trivial_count_query 1 --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/*.parquet')"

# Fewer files than readers ahead: a reader that found no file does not end the read.
for _ in 1 2 3 4 5; do
    ${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/count/{0,1}.parquet')"
done

# An error in a file read ahead names the file.
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/bad/*.parquet')" 2>&1 | grep -o -m1 "INCORRECT_DATA"
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/bad/*.parquet')" 2>&1 | grep -c -m1 "bad/1.parquet"
${CLICKHOUSE_CLIENT} --max_threads 1 --use_parquet_metadata_cache 1 --query "SELECT sum(x) FROM s3(s3_conn, filename = '${DIR}/bad/*.parquet')" 2>&1 | grep -c -m1 "bad/1.parquet"

# count() of a glob that also matches compressed files, and of its uncompressed part.
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/mixed/*', format = Parquet)"
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/mixed/*.parquet')"

# 16 files with 73 KB footers: once a footer is read, the row counts read ahead take one request per file and read
# about as much as the footer. Only the (at most 4) readers ahead that started before it take two requests, so 16 to
# 20 requests and about 1.2 MB; a fixed 64 KiB tail takes 31 requests, a 128 KiB one reads 2 MB.
# Objects this small are otherwise read whole by `remote_filesystem_read_prefetch`.
WIDE=$(seq 0 99 | sed 's/.*/toUInt8(number + &) AS c&/' | paste -sd, -)
for i in $(seq 0 15); do
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/wide/${i}.parquet', format = Parquet) SELECT ${WIDE} FROM numbers(10) SETTINGS output_format_parquet_row_group_size = 1, output_format_parquet_write_page_index = 0, output_format_parquet_write_bloom_filter = 0, output_format_parquet_max_dictionary_size = 1048576"
done
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --remote_filesystem_read_prefetch 0 --use_page_cache_for_object_storage 0 --enable_parallel_replicas 0 --table_engine_read_through_distributed_cache 0 --log_comment "${DIR}_wide" --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/wide/*.parquet', structure = 'c0 UInt8')"

# The first file has a 440 KB footer, the next 12 have 800 KB of data and tiny footers: their tails read ahead stay
# at the 128 KiB that is read without reading ahead, so about 1.7 MB in all, where 440 KB tails would read 4.2 MB.
WIDE=$(seq 0 599 | sed 's/.*/toUInt8(number + &) AS c&/' | paste -sd, -)
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/outlier/0.parquet', format = Parquet) SELECT ${WIDE} FROM numbers(10) SETTINGS output_format_parquet_row_group_size = 1, output_format_parquet_write_page_index = 0, output_format_parquet_write_bloom_filter = 0, output_format_parquet_max_dictionary_size = 1048576"
for i in $(seq 1 12); do
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/outlier/${i}.parquet', format = Parquet) SELECT toUInt8(number) AS c0 FROM numbers(800000) SETTINGS output_format_parquet_compression_method = 'none', output_format_parquet_max_dictionary_size = 0"
done
${CLICKHOUSE_CLIENT} $COUNT --max_threads 1 --remote_filesystem_read_prefetch 0 --use_page_cache_for_object_storage 0 --enable_parallel_replicas 0 --table_engine_read_through_distributed_cache 0 --log_comment "${DIR}_outlier" --query "SELECT count() FROM s3(s3_conn, filename = '${DIR}/outlier/*.parquet', structure = 'c0 UInt8')"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "SELECT ProfileEvents['S3GetObject'] BETWEEN 16 AND 23, ProfileEvents['ReadBufferFromS3Bytes'] < 1600000 FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '${DIR}_wide' AND type = 'QueryFinish'"
${CLICKHOUSE_CLIENT} --query "SELECT ProfileEvents['ReadBufferFromS3Bytes'] < 2500000 FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '${DIR}_outlier' AND type = 'QueryFinish'"
