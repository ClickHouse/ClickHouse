#!/usr/bin/env bash
# Tags: shard, no-fasttest, no-msan
# A query plan sent to another server names executable and WebAssembly user defined functions.
# `test_function` is configured in `tests/config/test_function.xml`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

MODULE="udf_plan_${CLICKHOUSE_DATABASE}"
FUNC="wasm_udf_plan_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} << EOF
DROP FUNCTION IF EXISTS ${FUNC};
DELETE FROM system.webassembly_modules WHERE name = '${MODULE}';
EOF

${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" \
    < "${CUR_DIR}/wasm/identity_int.wasm"

${CLICKHOUSE_CLIENT} << EOF
SET max_rows_to_group_by = 0;
CREATE FUNCTION ${FUNC} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'add' ARGUMENTS (x Int32, y Int32) RETURNS Int32;

SELECT '-- serialize_query_plan';
SELECT test_function(number, 1) AS y FROM remote('127.0.0.{1,2}', numbers(3)) WHERE test_function(number, 1) > 1 ORDER BY y
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT arrayMap(x -> test_function(x, 1), [number]) AS y FROM remote('127.0.0.{1,2}', numbers(3)) ORDER BY y
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT ${FUNC}(toInt32(number), toInt32(1)) AS y FROM remote('127.0.0.{1,2}', numbers(3)) WHERE ${FUNC}(toInt32(number), toInt32(1)) > 1 ORDER BY y
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

SELECT '-- make_distributed_plan';
SELECT JSONHas(explain, 1, 'fragments'), JSONExtractString(explain, 1, 'fallbackReason')
FROM (EXPLAIN fragments = 1, json = 1 SELECT sum(number + 1) FROM numbers(3) SETTINGS make_distributed_plan = 1);
SELECT JSONHas(explain, 1, 'fragments'), JSONExtractString(explain, 1, 'fallbackReason')
FROM (EXPLAIN fragments = 1, json = 1 SELECT sum(test_function(number, 1)) FROM numbers(3) SETTINGS make_distributed_plan = 1);
SELECT JSONHas(explain, 1, 'fragments'), replace(JSONExtractString(explain, 1, 'fallbackReason'), '${FUNC}', 'wasm_f')
FROM (EXPLAIN fragments = 1, json = 1 SELECT sum(${FUNC}(toInt32(number), toInt32(1))) FROM numbers(3) SETTINGS make_distributed_plan = 1);
SELECT JSONHas(explain, 1, 'fragments'), JSONExtractString(explain, 1, 'fallbackReason')
FROM (EXPLAIN fragments = 1, json = 1 WITH x -> x + 1 AS test_function SELECT sum(arraySum(arrayMap(test_function, [number]))) FROM numbers(3) SETTINGS make_distributed_plan = 1);
SELECT JSONHas(explain, 1, 'fragments'), JSONExtractString(explain, 1, 'fallbackReason')
FROM (EXPLAIN fragments = 1, json = 1 SELECT sum(arraySum(arrayMap(test_function, [number], [toUInt64(1)]))) FROM numbers(3) SETTINGS make_distributed_plan = 1);
SELECT sum(test_function(number, 1)) FROM numbers(3) SETTINGS make_distributed_plan = 1;
SELECT sum(${FUNC}(toInt32(number), toInt32(1))) FROM numbers(3) SETTINGS make_distributed_plan = 1;

DROP FUNCTION ${FUNC};
DELETE FROM system.webassembly_modules WHERE name = '${MODULE}';
EOF
