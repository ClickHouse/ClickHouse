#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the fast test build has no WebAssembly runtime.
# no-msan: the same limit as for the other WebAssembly tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Functions and modules are global objects, so their names have the database name as a prefix.
P="${CLICKHOUSE_DATABASE}_"
MODULE="${P}aggregate_abi"

${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}/wasm/aggregate_abi.wasm"

${CLICKHOUSE_CLIENT} << EOF
-- The state cannot be written to disk or sent to another server.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;
SET enable_parallel_replicas = 0;

SELECT '-- definitions that are not correct';
-- The module has no \`merge\` step for this prefix.
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'nomerge' ARGUMENTS (x Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
-- The module has no step for this prefix.
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'unknown' ARGUMENTS (x Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
-- With \`RETURNS\`, the module must have the \`finalize\` step.
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64 RETURNS Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64 ABI ROW_DIRECT; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS () STATE Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Nullable(Int64), w Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x LowCardinality(Int64), w Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (state Int64, w Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE AggregateFunction(sum, Int64); -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE LowCardinality(String); -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION ${P}bad LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Tuple(); -- { serverError BAD_ARGUMENTS }
-- A name with a combinator suffix is not possible to call.
CREATE AGGREGATE FUNCTION ${P}badIf LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64; -- { serverError BAD_ARGUMENTS }
CREATE AGGREGATE FUNCTION sum LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64; -- { serverError FUNCTION_ALREADY_EXISTS }

CREATE AGGREGATE FUNCTION ${P}wsum LANGUAGE WASM FROM '${MODULE}' :: 'wsum'
    ARGUMENTS (x Int64, w Int64) STATE Int64 SETTINGS serialization_format = 'RowBinary';

SELECT '-- calls that are not correct';
SELECT ${P}wsum(number) FROM numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ${P}wsum(toString(number), 1) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ${P}wsum(1)(number, 1) FROM numbers(10); -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }
SELECT ${P}wsum(number, 1) RESPECT NULLS FROM numbers(10); -- { serverError NOT_IMPLEMENTED }
CREATE AGGREGATE FUNCTION ${P}wsum LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64; -- { serverError FUNCTION_ALREADY_EXISTS }

SELECT '-- guest errors';
CREATE AGGREGATE FUNCTION ${P}loop LANGUAGE WASM FROM '${MODULE}' :: 'loop'
    ARGUMENTS (x Int64) STATE Int64 SETTINGS serialization_format = 'RowBinary';
SELECT ${P}loop(number) FROM numbers(10) SETTINGS webassembly_udf_max_fuel = 1000; -- { serverError WASM_ERROR }

-- Without fuel, only the cancellation of the query stops the guest.
CREATE AGGREGATE FUNCTION ${P}loop_no_fuel LANGUAGE WASM FROM '${MODULE}' :: 'loop'
    ARGUMENTS (x Int64) STATE Int64 SETTINGS serialization_format = 'RowBinary', webassembly_udf_enable_fuel = false;
SELECT ${P}loop_no_fuel(number) FROM numbers(10) SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED, QUERY_WAS_CANCELLED, WASM_ERROR }
SELECT number % 3 AS k, ${P}loop_no_fuel(number) FROM numbers(10) GROUP BY k SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED, QUERY_WAS_CANCELLED, WASM_ERROR }
SELECT ${P}loop_no_fuel(number) OVER (ORDER BY number) FROM numbers(10) SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED, QUERY_WAS_CANCELLED, WASM_ERROR }
SELECT arrayReduce('${P}loop_no_fuel', [number]) FROM numbers(10) SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED, QUERY_WAS_CANCELLED, WASM_ERROR }

-- The guest returns too many states.
CREATE AGGREGATE FUNCTION ${P}extrarow LANGUAGE WASM FROM '${MODULE}' :: 'extrarow'
    ARGUMENTS (x Int64) STATE Int64 SETTINGS serialization_format = 'RowBinary';
SELECT ${P}extrarow(number) FROM numbers(10); -- { serverError WASM_ERROR }

-- The format of the definition does not agree with the guest.
CREATE AGGREGATE FUNCTION ${P}wsum_msgpack LANGUAGE WASM FROM '${MODULE}' :: 'wsum' ARGUMENTS (x Int64, w Int64) STATE Int64;
SELECT ${P}wsum_msgpack(number, 1) FROM numbers(10); -- { serverError WASM_ERROR }

SELECT '-- the function is correct after the errors of other functions';
SELECT ${P}wsum(number, 1) FROM numbers(10);

SELECT '-- drop';
DROP FUNCTION ${P}wsum;
SELECT ${P}wsum(number, 1) FROM numbers(10); -- { serverError UNKNOWN_FUNCTION }
SELECT count() FROM system.functions WHERE name = '${P}wsum';

DROP FUNCTION ${P}loop;
DROP FUNCTION ${P}loop_no_fuel;
DROP FUNCTION ${P}extrarow;
DROP FUNCTION ${P}wsum_msgpack;
DELETE FROM system.webassembly_modules WHERE name = '${MODULE}';
EOF
