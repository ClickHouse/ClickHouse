#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# Every DeltaLake table that has been read keeps a kernel engine. The engines run on one task executor
# shared by the process, so the number of threads must not grow with the number of tables: it used to grow
# by at least one per table, since each engine owned a runtime with its own thread.
#
# `clickhouse-local` keeps the threads of other tests out of the count, and `system.stack_trace` lists every
# thread of the process, including those that the kernel creates. The baseline is taken after one table
# has been read, so the shared executor already exists; the bound leaves room for its blocking pool.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_shared_executor"
trap 'rm -rf "${TABLE_PATH}" 2>/dev/null' EXIT
rm -rf "${TABLE_PATH}"

# An empty Delta table with one column, written by hand.
mkdir -p "${TABLE_PATH}/_delta_log"
cat > "${TABLE_PATH}/_delta_log/00000000000000000000.json" <<JSON
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-shared-executor","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}
JSON

TABLES=200

read_table() {
    echo "CREATE TABLE t_$1 ENGINE = DeltaLakeLocal('${TABLE_PATH}'); SELECT count() FROM t_$1 FORMAT Null;"
}

QUERY="$(read_table 0)"
QUERY+="CREATE TABLE threads_before ENGINE = Memory AS SELECT count() AS c FROM system.stack_trace;"
for i in $(seq 1 "${TABLES}"); do
    QUERY+="$(read_table "${i}")"
done
QUERY+="SELECT (SELECT count() FROM system.stack_trace) - (SELECT c FROM threads_before) < ${TABLES} / 2;"

${CLICKHOUSE_LOCAL} --query "${QUERY}"
