#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# `CREATE FUNCTION IF NOT EXISTS` of an existing WASM function does nothing, without loading the module.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

MODULE="host_api_${CLICKHOUSE_DATABASE}"
FUNCTION="wasm_random_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP FUNCTION IF EXISTS ${FUNCTION}"
${CLICKHOUSE_CLIENT} -q "DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'"

${CLICKHOUSE_CLIENT}\
    -q "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" \
    < "${CUR_DIR}"/wasm/host_api.wasm

${CLICKHOUSE_CLIENT} -m -q "
CREATE FUNCTION ${FUNCTION} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'test_random' ARGUMENTS (UInt32) RETURNS UInt32;

CREATE FUNCTION IF NOT EXISTS ${FUNCTION} LANGUAGE WASM ABI ROW_DIRECT FROM 'no_such_module_${CLICKHOUSE_DATABASE}' :: 'test_random' ARGUMENTS (UInt32) RETURNS UInt32;
CREATE FUNCTION IF NOT EXISTS ${FUNCTION} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'no_such_export' ARGUMENTS (UInt32) RETURNS UInt32;
CREATE FUNCTION IF NOT EXISTS ${FUNCTION} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'test_random' ARGUMENTS (UInt32, UInt32, UInt32) RETURNS UInt64;

SELECT toTypeName(${FUNCTION}(1::UInt32));
"

${CLICKHOUSE_CLIENT} -q "DROP FUNCTION IF EXISTS ${FUNCTION}"
${CLICKHOUSE_CLIENT} -q "DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'"
