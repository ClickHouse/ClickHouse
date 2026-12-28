#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# A read of a Delta Lake table reports the `numRecords` of the data files it reads as the total
# number of rows to read, so that the progress of the query is known.
# https://github.com/ClickHouse/ClickHouse/issues/128400

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_total_rows"
trap 'rm -rf "${TABLE_PATH:?}"; ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"' EXIT

# A table written by Spark: 48 data files with 56 rows in total, with `numRecords` in the statistics.
rm -rf "${TABLE_PATH:?}"
mkdir -p "${TABLE_PATH}"
cp -r "$CUR_DIR"/data_delta_lake/lakehouses/spark_catalog/test/t0/. "${TABLE_PATH}/"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
${CLICKHOUSE_CLIENT} --allow_experimental_delta_kernel_rs 1 --query "CREATE TABLE ${TABLE} ENGINE = DeltaLakeLocal('${TABLE_PATH}')"

# Read the string column from every file. The `INT96` timestamps in `c0` exceed the range of the Parquet reader on this release.
set -eo pipefail
${CLICKHOUSE_CURL} -fsS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1&use_query_condition_cache=0&allow_experimental_delta_kernel_rs=1" \
    -d "SELECT sum(length(c2)) FROM ${TABLE}" | grep -i '^X-ClickHouse-Summary' | grep -o '"total_rows_to_read":"[0-9]*"'
