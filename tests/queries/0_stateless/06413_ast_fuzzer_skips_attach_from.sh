#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the server-side AST fuzzer (`ast_fuzzer_runs` is an experimental setting).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_memory"
CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0"

$CLIENT --query "CREATE DATABASE $DB ENGINE = Memory"
$CLIENT --query "INSERT INTO FUNCTION file('${CLICKHOUSE_TEST_UNIQUE_NAME}/data.TSV', 'TSV', 'x UInt64') VALUES (42)"
$CLICKHOUSE_CLIENT --query "SET send_logs_level = 'fatal'; SET ast_fuzzer_any_query = 1, ast_fuzzer_runs = 30; ATTACH TABLE $DB.seed FROM '${CLICKHOUSE_TEST_UNIQUE_NAME}' (x UInt64) ENGINE = File(TSV)"
$CLIENT --query "SELECT count() FROM system.tables WHERE database = '$DB' AND startsWith(name, '__fuzz_')"
$CLIENT --query "SELECT sum(x) FROM $DB.seed"
$CLIENT --query "DROP DATABASE $DB SYNC"
rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"
