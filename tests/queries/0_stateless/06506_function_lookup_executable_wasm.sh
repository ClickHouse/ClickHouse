#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the WebAssembly UDF engine is not built in fasttest.
# Tag no-msan: the wasmtime engine behind WASM UDFs is not instrumented for MSan.

# The lookup of built-in, executable and WebAssembly functions by name: in a query (the analyzer), in a TTL
# (`ActionsVisitor`) and in an engine argument (`FunctionProperties`), also when two functions have the same name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SCRIPTS_DIR="${CUR_DIR}/scripts_udf"
WASM_CONFIG="${CUR_DIR}/../../config/config.d/wasm_udf.xml"
DATA_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}.d"
rm -rf "${DATA_DIR}"
# The default `user_scripts_path`. WebAssembly modules are stored there too, so it must be private to the test.
mkdir -p "${DATA_DIR}/user_scripts"
cp "${SCRIPTS_DIR}/add_parameter.sh" "${DATA_DIR}/user_scripts/"

echo '-- With the WebAssembly engine'
${CLICKHOUSE_LOCAL} --path "${DATA_DIR}" --config-file "${WASM_CONFIG}" --queries-file /dev/stdin -- \
    --user_defined_executable_functions_config="${SCRIPTS_DIR}/add_parameter.xml" <<EOF
INSERT INTO system.webassembly_modules (name, code) SELECT 'm', raw_blob FROM file('${CUR_DIR}/wasm/identity_int.wasm', RawBLOB);
CREATE FUNCTION wasm_add LANGUAGE WASM ABI ROW_DIRECT FROM 'm' :: 'add' ARGUMENTS (x Int32, y Int32) RETURNS Int32 DETERMINISTIC;
CREATE FUNCTION wasm_add_volatile LANGUAGE WASM ABI ROW_DIRECT FROM 'm' :: 'add' ARGUMENTS (x Int32, y Int32) RETURNS Int32;
CREATE FUNCTION test_function LANGUAGE WASM ABI ROW_DIRECT FROM 'm' :: 'identity_raw' ARGUMENTS (x Int32) RETURNS Int32;
CREATE FUNCTION test_function_deterministic AS x -> x * 3;

SELECT 'call', add_parameter(10)(number), wasm_add(number::Int32, 1::Int32) FROM numbers(2) ORDER BY number;
SELECT 'bare name', arrayMap(wasm_add, [1::Int32], [2::Int32]);
WITH x -> x * 2 AS add_parameter SELECT 'lambda with the name of an executable function', arrayMap(add_parameter, [3]);
SELECT add_parameter(number) FROM numbers(2); -- { serverError BAD_ARGUMENTS }
SELECT wasm_add(1)(1::Int32, 2::Int32); -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
SELECT length(1)('a'); -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }

CREATE TABLE ttl (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE add_parameter(10)(x) > 11;
INSERT INTO ttl SELECT '2000-01-01 00:00:00', number FROM numbers(4);
OPTIMIZE TABLE ttl FINAL;
SELECT 'left by the TTL', x FROM ttl ORDER BY x;
CREATE TABLE ttl2 (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE wasm_add(1)(x::Int32, 1::Int32) > 1; -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
CREATE TABLE ttl2 (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE length(1)(toString(x)) > 1; -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
CREATE TABLE ttl2 (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE no_such_function(x) > 1; -- { serverError UNKNOWN_FUNCTION }
CREATE TABLE ttl_empty_parameters (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE length()(toString(x)) > 1;
DROP TABLE ttl_empty_parameters;

CREATE TABLE seed (x UInt8) ENGINE = GenerateRandom(add_parameter(10)(1));

DROP TABLE ttl;
DROP TABLE seed;
EOF

# Check the message: without the properties of the function, the argument is refused with the same error code.
${CLICKHOUSE_LOCAL} --path "${DATA_DIR}" --config-file "${WASM_CONFIG}" --query "
CREATE TABLE seed2 (x UInt8) ENGINE = GenerateRandom(toUInt64(wasm_add_volatile(1::Int32, 2::Int32)))" 2>&1 \
    | grep -o 'calls the non-deterministic function wasm_add_volatile'

echo '-- Without the WebAssembly engine'
${CLICKHOUSE_LOCAL} --path "${DATA_DIR}" --queries-file /dev/stdin -- \
    --user_defined_executable_functions_config="${CUR_DIR}/../../config/test_function.xml" <<'EOF'
SELECT wasm_add(1::Int32, 2::Int32); -- { serverError SUPPORT_IS_DISABLED }
SELECT arrayMap(wasm_add, [1::Int32], [2::Int32]); -- { serverError SUPPORT_IS_DISABLED }
WITH (x, y) -> x * y AS wasm_add SELECT 'lambda with the name of a WebAssembly function', arrayMap(wasm_add, [3], [4]);
SELECT 'executable and WebAssembly function of one name', arrayMap(test_function, [1::UInt64], [2::UInt64]);
SELECT 'executable and SQL function of one name', arrayMap(test_function_deterministic, [5]);
CREATE TABLE ttl2 (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE wasm_add(x::Int32, 1::Int32) > 1; -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE seed2 (x UInt8) ENGINE = GenerateRandom(toUInt64(wasm_add(1::Int32, 2::Int32))); -- { serverError SUPPORT_IS_DISABLED }
EOF

echo '-- A name hidden by an alias is not a used function'
${CLICKHOUSE_CLIENT} <<'EOF'
WITH 2 AS negate SELECT arrayPartialSort(negate, [3, 1, 2]) FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT has(used_functions, 'arrayPartialSort'), has(used_functions, 'negate') FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'WITH 2 AS negate%';
EOF

rm -rf "${DATA_DIR}"
