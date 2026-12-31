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

TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_total_rows"
trap 'rm -rf "${TABLE_PATH}" 2>/dev/null' EXIT
rm -rf "${TABLE_PATH}"

# The Delta table is written by hand: two Parquet data files of 100 and 200 rows, and a `_delta_log`
# whose `add` actions record `numRecords` in `stats`. The Delta Lake writer of this version does not
# record `stats` in the form that the reader understands, so it is not used here.
mkdir -p "${TABLE_PATH}/_delta_log"
${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION file('${TABLE_PATH}/part-0.parquet', Parquet, 'x Int64') SELECT number FROM numbers(100)"
${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION file('${TABLE_PATH}/part-1.parquet', Parquet, 'x Int64') SELECT number FROM numbers(200)"
SIZE_0=$(stat -c %s "${TABLE_PATH}/part-0.parquet")
SIZE_1=$(stat -c %s "${TABLE_PATH}/part-1.parquet")
cat > "${TABLE_PATH}/_delta_log/00000000000000000000.json" <<JSON
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-delta-total-rows","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}
{"add":{"path":"part-0.parquet","partitionValues":{},"size":${SIZE_0},"modificationTime":1700000000000,"dataChange":true,"stats":"{\"numRecords\":100}"}}
{"add":{"path":"part-1.parquet","partitionValues":{},"size":${SIZE_1},"modificationTime":1700000000000,"dataChange":true,"stats":"{\"numRecords\":200}"}}
JSON

# `X-ClickHouse-Summary` has the progress of the whole query, sent after it finishes with `wait_end_of_query`.
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1&use_query_condition_cache=0&allow_experimental_delta_kernel_rs=1" \
    -d "SELECT sum(x) FROM deltaLakeLocal('${TABLE_PATH}')" | grep -i '^X-ClickHouse-Summary' | grep -o '"total_rows_to_read":"[0-9]*"'
