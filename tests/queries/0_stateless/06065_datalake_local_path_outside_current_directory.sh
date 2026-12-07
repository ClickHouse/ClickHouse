#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs the Avro and Parquet libraries, which the fast test does not build.

# https://github.com/ClickHouse/ClickHouse/issues/137849
# `clickhouse-local` accepts a local data lake table that is not below its current directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Absolute, because the test changes the current directory.
BASE_DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE_PATH="${BASE_DIR}/warehouse/t"

rm -rf "${BASE_DIR}"
mkdir -p "${BASE_DIR}/elsewhere" "${BASE_DIR}/warehouse"
trap 'rm -rf "${BASE_DIR}"' EXIT

# Neither the table nor its parent directory is below the current directory.
cd "${BASE_DIR}/elsewhere" || exit 1

echo "--- clickhouse-local: create, insert, read"
${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg 1 -q "
CREATE TABLE t (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}');
INSERT INTO t VALUES (1), (2), (3);
SELECT sum(x) FROM t;" < /dev/null

echo "--- clickhouse-local: table function"
${CLICKHOUSE_LOCAL} -q "
DESCRIBE icebergLocal('${TABLE_PATH}');
SELECT count(), sum(x) FROM icebergLocal('${TABLE_PATH}');" < /dev/null

echo "--- the server still requires user_files_path"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM icebergLocal('${TABLE_PATH}')" 2>&1 | grep -o -m1 'PATH_ACCESS_DENIED'
