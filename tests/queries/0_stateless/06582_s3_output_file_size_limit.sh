#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

prefix="${CLICKHOUSE_TEST_UNIQUE_NAME}/export.v1"
${CLICKHOUSE_CLIENT} --query "
    SET max_threads = 1, max_insert_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;
    SET output_file_size_limit = 1, s3_truncate_on_insert = 0, s3_create_new_file_on_insert = 0;
    -- Fail at the second name, leaving the completed first object in place.
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/data.1.tsv', format=TSV) SELECT 42;
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/data.tsv', format=TSV) SELECT number FROM numbers(200); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/data.tsv', format=TSV) SELECT number FROM numbers(100, 200) SETTINGS s3_create_new_file_on_insert = 1;
    SELECT _file, count(), min(x), max(x) FROM s3(s3_conn, filename='${prefix}/data*.tsv', format=TSV, structure='x UInt64') GROUP BY _file ORDER BY _file;

    -- Replace just two objects. A wildcard reader still sees the rest.
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/data.tsv', format=TSV) SELECT number FROM numbers(500, 200) SETTINGS s3_truncate_on_insert = 1;
    SELECT _file, count(), min(x), max(x) FROM s3(s3_conn, filename='${prefix}/data*.tsv', format=TSV, structure='x UInt64') GROUP BY _file ORDER BY _file;
    SELECT count() FROM s3(s3_conn, filename='${prefix}/data.tsv', format=TSV, structure='x UInt64');

    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/p_{_partition_id}.tsv', format=TSV, structure='x UInt64') PARTITION BY x % 2 SELECT number FROM numbers(100); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/p_{_partition_id}_{_file_id}.tsv', format=TSV, structure='x UInt64') PARTITION BY x % 2 SELECT number FROM numbers(200);
    SELECT _file, count(), sum(x) FROM s3(s3_conn, filename='${prefix}/p_*.tsv', format=TSV, structure='x UInt64') GROUP BY _file ORDER BY _file;
    -- Hive generates its own first name in each directory and omits the partition column from the data.
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/hive', format=TSV, structure='p String, x UInt64', partition_strategy='hive')
        PARTITION BY p SELECT toString(number % 2), number FROM numbers(200);
    SELECT uniqExact(_file), count(), sum(x) FROM s3(s3_conn, filename='${prefix}/hive/**.tsv', format=TSV, structure='x UInt64');
"
