#!/usr/bin/env bash
# Regression: `RENAME DATABASE` must not wait for a lazy table (`lazy_load_tables = 1`) that is being loaded, because
# loading can need the locks which the rename holds: the database mutex, to resolve another table of the same database,
# and the DDL guard of the database, to read `engine_full` from `system.databases`. Both queries hung forever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress profile runs the server-side AST fuzzer for every query type. Keep the DDL of this file out of it:
# a fuzzed rewrite of it would leave other tables in the lazily loaded database.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0"

function run_case()
{
    local name=$1
    local scalar=$2
    local db="${CLICKHOUSE_DATABASE}_lazy_${name}"
    local out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}"

    # Loading the table runs the scalar subqueries. `sleep` gives the rename enough time to start before the locks are needed.
    $CLICKHOUSE_CLIENT -q "
        DROP DATABASE IF EXISTS ${db};
        DROP DATABASE IF EXISTS ${db}_new;
        CREATE DATABASE ${db} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
        CREATE TABLE ${db}.src (id UInt64) ENGINE = MergeTree ORDER BY tuple();
        CREATE TABLE ${db}.dst (x UInt64, d Date) ENGINE = MergeTree ORDER BY tuple()
            TTL d + INTERVAL 1 DAY DELETE WHERE (x + (SELECT toUInt64(sleep(3))) + ${scalar//DB/${db}}) IN (SELECT id FROM ${db}.src);
        DETACH DATABASE ${db};
        ATTACH DATABASE ${db};"

    $CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}.dst" > "${out}.select" 2>&1 &
    local select_pid=$!

    # The rename never succeeds here: before and after the load it is refused because `dst` depends on `src`.
    while kill -0 "$select_pid" 2> /dev/null
    do
        $CLICKHOUSE_CLIENT -q "RENAME DATABASE ${db} TO ${db}_new" 2>&1
    done > "${out}.rename"
    wait "$select_pid"

    echo "${name}: select $(cat "${out}.select"), refused during the load: $(grep -c -m1 'because the table is being loaded' "${out}.rename")"

    # The loaded table does not forbid the rename.
    $CLICKHOUSE_CLIENT -q "RENAME DATABASE ${db} TO ${db}_new SETTINGS check_table_dependencies = 0"
    $CLICKHOUSE_CLIENT -q "SELECT '${name}: tables after the rename', groupArray(name) FROM (SELECT name FROM system.tables WHERE database = '${db}_new' ORDER BY name)"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_new SETTINGS check_table_dependencies = 0"
    rm -f "${out}.select" "${out}.rename"
}

run_case mutex "0" > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_1" 2>&1 &
run_case guard "(SELECT count() FROM system.databases WHERE name = 'DB' AND NOT ignore(engine_full))" > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_2" 2>&1 &
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_1" "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_2"
rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_1" "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_2"
