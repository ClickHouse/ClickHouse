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

# An empty Delta table is bootstrapped by hand (a v0 `_delta_log` with only protocol and metaData),
# because ClickHouse cannot initialize a Delta transaction log itself in this version.
mkdir -p "${TABLE_PATH}/_delta_log"
cat > "${TABLE_PATH}/_delta_log/00000000000000000000.json" <<JSON
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-delta-total-rows","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}
JSON

# One data file per insert: 100 and 200 rows.
${CLICKHOUSE_LOCAL} --allow_experimental_delta_lake_writes=1 --query "INSERT INTO FUNCTION deltaLakeLocal('${TABLE_PATH}') SELECT number AS x FROM numbers(100)"
${CLICKHOUSE_LOCAL} --allow_experimental_delta_lake_writes=1 --query "INSERT INTO FUNCTION deltaLakeLocal('${TABLE_PATH}') SELECT number AS x FROM numbers(200)"

# `X-ClickHouse-Summary` has the progress of the whole query, sent after it finishes with `wait_end_of_query`.
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1&use_query_condition_cache=0&allow_experimental_delta_kernel_rs=1" \
    -d "SELECT sum(x) FROM deltaLakeLocal('${TABLE_PATH}')" | grep -i '^X-ClickHouse-Summary' | grep -o '"total_rows_to_read":"[0-9]*"'
