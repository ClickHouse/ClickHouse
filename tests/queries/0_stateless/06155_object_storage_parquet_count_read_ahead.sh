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
