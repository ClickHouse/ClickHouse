#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# A deterministic WebAssembly UDF runs only on the values that the rows use: not on the default value of a `LowCardinality`
# dictionary, not on the values of filtered, deleted, hidden and unmatched rows and not on the value behind a NULL.
# All of these are 0 here, and `fib` traps on 0.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

MODULE="faulty_${CLICKHOUSE_DATABASE}"
FUNCTION="wasm_fib_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP FUNCTION IF EXISTS ${FUNCTION}"
${CLICKHOUSE_CLIENT} -q "DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'"

${CLICKHOUSE_CLIENT} \
    -q "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" \
    < "${CUR_DIR}"/wasm/faulty.wasm

${CLICKHOUSE_CLIENT} --allow_suspicious_low_cardinality_types 1 -m -q "
CREATE FUNCTION ${FUNCTION} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'fib' ARGUMENTS (UInt32) RETURNS UInt32 DETERMINISTIC;

CREATE TABLE t (id UInt32, v LowCardinality(UInt32), l LowCardinality(Nullable(UInt32)), n Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (1, 5, 5, 5), (3, 0, 0, 0), (2, 6, NULL, NULL), (4, 0, 0, 0), (5, 0, 0, 0);

SELECT id, ${FUNCTION}(v), ${FUNCTION}(l), ${FUNCTION}(n) FROM t WHERE id < 3 ORDER BY id;

-- A JOIN with a LIMIT keeps the values of the rows without a match.
SELECT id, ${FUNCTION}(v), ${FUNCTION}(l), ${FUNCTION}(n) FROM t INNER JOIN (SELECT arrayJoin([1, 2]) AS id) AS r USING (id) LIMIT 10
SETTINGS join_algorithm = 'hash', query_plan_min_columns_for_join_lazy_indexing = 1, query_plan_join_swap_table = 0, query_plan_optimize_lazy_materialization = 0, enable_join_runtime_filters = 0, max_threads = 1;

DELETE FROM t WHERE id IN (3, 5);
CREATE ROW POLICY p ON t USING id != 4 TO ALL;
SELECT id, ${FUNCTION}(v), ${FUNCTION}(l), ${FUNCTION}(n) FROM t ORDER BY id;

DROP ROW POLICY p ON t;
DROP TABLE t;

-- A block with more rows than dictionary entries, where only the default is unused.
SELECT sum(${FUNCTION}(toLowCardinality(if(number % 3 = 0, NULL, toUInt32(number % 3))))) FROM numbers(90);
"

${CLICKHOUSE_CLIENT} -q "DROP FUNCTION IF EXISTS ${FUNCTION}"
${CLICKHOUSE_CLIENT} -q "DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'"
