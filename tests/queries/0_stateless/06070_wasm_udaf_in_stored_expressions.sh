#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the fast test build has no WebAssembly runtime.
# no-msan: the same limit as for the other WebAssembly tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table can call a WebAssembly aggregate function in its stored expressions through `arrayReduce`.
# The table loads these expressions at startup, where there is no query.
# Both runs share one data path, so the second run loads the table of the first run.
WASM_CONFIG="$CUR_DIR/../../config/config.d/wasm_udf.xml"
DATA_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}.d"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

${CLICKHOUSE_LOCAL} --path "${DATA_DIR}" --config-file "${WASM_CONFIG}" --queries-file /dev/stdin << EOF
INSERT INTO system.webassembly_modules (name, code)
SELECT 'stored_module', raw_blob FROM file('${CUR_DIR}/wasm/aggregate_abi.wasm', RawBLOB);

CREATE AGGREGATE FUNCTION stored_avg LANGUAGE WASM FROM 'stored_module' :: 'avg'
    ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64 DETERMINISTIC SETTINGS serialization_format = 'RowBinary';

CREATE TABLE t
(
    x Float64,
    y Float64 DEFAULT arrayReduce('stored_avg', [x, 1.]),
    INDEX i arrayReduce('stored_avg', [x, 3.]) TYPE minmax
)
ENGINE = MergeTree ORDER BY arrayReduce('stored_avg', [x, 5.]);

INSERT INTO t (x) VALUES (3), (7);
SELECT 'created', x, y FROM t ORDER BY x;
EOF

${CLICKHOUSE_LOCAL} --path "${DATA_DIR}" --config-file "${WASM_CONFIG}" --queries-file /dev/stdin << EOF
SELECT 'loaded', x, y FROM t ORDER BY x;
INSERT INTO t (x) VALUES (11);
OPTIMIZE TABLE t FINAL;
SELECT 'merged', x, y FROM t ORDER BY x;
EOF

rm -rf "${DATA_DIR}"
