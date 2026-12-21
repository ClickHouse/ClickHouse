#!/usr/bin/env bash
# Tags: no-fasttest
# ^ no-fasttest: Iceberg needs Avro and Parquet, and the S3 part needs MinIO

# With `iceberg_delete_data_on_drop`, `DROP TABLE` deletes the files of an Iceberg table at a relative
# path and on S3, so the table can be created again at the same path.
# https://github.com/ClickHouse/ClickHouse/issues/108524

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

cd "${CLICKHOUSE_TMP}" || exit 1
dir="${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "./${dir}"
# Keeps `${dir}` from being removed with the emptied table directory.
mkdir -p "./${dir}/other"
echo keep > "./${dir}/other/keep"

echo "relative path"
# The setting is passed on the command line: the background drop of an `Atomic` table does not see a session `SET`.
${CLICKHOUSE_LOCAL} --iceberg_delete_data_on_drop 1 --allow_insert_into_iceberg 1 --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k Int64) ENGINE = IcebergLocal('${dir}/t/');
    INSERT INTO d.t SELECT number FROM numbers(10);
    DROP TABLE d.t SYNC;
    CREATE TABLE d.t (k Int64) ENGINE = IcebergLocal('${dir}/t/');
    SELECT count() FROM d.t;
    DROP TABLE d.t SYNC;"
(cd "./${dir}" && find . -type f | sort)
rm -rf "./${dir}"

echo "s3"
url="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
# A key that starts with the key of the table must survive.
${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION s3('${url}/t_other/keep.tsv', 'test', 'testtest', 'TSV', 'x UInt8') VALUES (1)"
${CLICKHOUSE_LOCAL} --iceberg_delete_data_on_drop 1 --allow_insert_into_iceberg 1 --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k Int64) ENGINE = IcebergS3('${url}/t', 'test', 'testtest');
    INSERT INTO d.t SELECT number FROM numbers(10);
    DROP TABLE d.t SYNC;"
${CLICKHOUSE_LOCAL} --query "
    SELECT replaceOne(_path, '${CLICKHOUSE_TEST_UNIQUE_NAME}', 'UNIQUE') FROM s3('${url}/**', 'test', 'testtest', 'One') ORDER BY ALL"
