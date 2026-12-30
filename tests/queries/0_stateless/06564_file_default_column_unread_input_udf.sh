#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The default of a requested column reads a column of the data through a user-defined SQL function.
# A user-defined function is global, so its name is unique to the test database.

FUNCTION_NAME="f_06564_${CLICKHOUSE_DATABASE}"
FILE_NAME="${CLICKHOUSE_DATABASE}_06564.jsonl"
STRUCTURE="id UInt32 DEFAULT 5, d UInt32 DEFAULT ${FUNCTION_NAME}(), other UInt32 DEFAULT id + 2"

$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${FUNCTION_NAME} AS () -> id + 1"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${FILE_NAME}', JSONEachRow, 'other UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (100)"
$CLICKHOUSE_CLIENT -q "SELECT d, other FROM file('${FILE_NAME}', JSONEachRow, '${STRUCTURE}')"
$CLICKHOUSE_CLIENT -q "SELECT d FROM file('${FILE_NAME}', JSONEachRow, '${STRUCTURE}')"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${FUNCTION_NAME}"
