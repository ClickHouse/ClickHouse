#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# By default, an insert into Iceberg doesn't split a data file by the number of rows, only by its size
# (iceberg_insert_max_bytes_in_data_file): 3 million rows of one stream go into a single file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${ROOT}"
mkdir -p "${ROOT}"
trap 'rm -rf "${ROOT}"' EXIT

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (x Int64) ENGINE = IcebergLocal('${ROOT}/t/')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --max_insert_threads 1 --max_threads 1 \
    --query "INSERT INTO t SELECT number FROM numbers(3000000)"
${CLICKHOUSE_CLIENT} --query "SELECT count(), min(x), max(x) FROM t"
find "${ROOT}/t/" -name '*.parquet' | wc -l
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
