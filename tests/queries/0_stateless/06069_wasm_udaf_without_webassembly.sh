#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A definition of a WebAssembly aggregate function stays in the storage of SQL objects
# when the server starts without WebAssembly support. A call of the function must say so.
# `clickhouse-local` runs without WebAssembly support, and it loads the stored definitions.
DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}/user_defined"

echo "CREATE AGGREGATE FUNCTION stored_avg LANGUAGE WASM FROM 'no_such_module' :: 'avg' ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64" \
    > "${DATA_DIR}/user_defined/function_stored_avg.sql"

for query in \
    "SELECT stored_avg(number) FROM numbers(3)" \
    "SELECT stored_avg(number) OVER () FROM numbers(3)"
do
    echo "${query}"
    ${CLICKHOUSE_LOCAL} --path="${DATA_DIR}" --query "${query}" 2>&1 | grep -o -m1 -E "SUPPORT_IS_DISABLED|UNKNOWN_FUNCTION"
done

rm -rf "${DATA_DIR}"
