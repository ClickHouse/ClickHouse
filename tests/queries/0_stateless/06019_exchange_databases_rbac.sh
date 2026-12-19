#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXCHANGE DATABASES` requires the grants of `RENAME DATABASE` in both directions.

A="${CLICKHOUSE_DATABASE}_a"
B="${CLICKHOUSE_DATABASE}_b"
USER="user_${CLICKHOUSE_DATABASE}"
POLICY="policy_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        DROP DATABASE IF EXISTS ${A}; DROP DATABASE IF EXISTS ${B}; DROP USER IF EXISTS ${USER};
        DROP ROW POLICY IF EXISTS ${POLICY} ON ${B}.t" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${A} ENGINE = Atomic;
    CREATE DATABASE ${B} ENGINE = Atomic;
    CREATE TABLE ${A}.t (s String) ENGINE = Memory;
    INSERT INTO ${A}.t VALUES ('a');
    CREATE USER ${USER};
"

function exchange()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" -q "EXCHANGE DATABASES $1 AND $2" 2>&1 | grep -o -m1 "([A-Z_]*)$" || echo "OK"
}

echo "-- no grants"
exchange "${A}" "${B}"

echo "-- the grants of RENAME DATABASE a TO b"
${CLICKHOUSE_CLIENT} -q "
    GRANT SELECT, DROP DATABASE ON ${A}.* TO ${USER};
    GRANT CREATE DATABASE, INSERT ON ${B}.* TO ${USER};
"
exchange "${A}" "${B}"
exchange "${B}" "${A}"

echo "-- the grants of RENAME DATABASE b TO a without one of them"
${CLICKHOUSE_CLIENT} -q "
    GRANT SELECT ON ${B}.* TO ${USER};
    GRANT CREATE DATABASE, INSERT ON ${A}.* TO ${USER};
"
exchange "${A}" "${B}"

echo "-- all grants"
${CLICKHOUSE_CLIENT} -q "GRANT DROP DATABASE ON ${B}.* TO ${USER}"
exchange "${A}" "${B}"
${CLICKHOUSE_CLIENT} -q "SELECT s FROM ${B}.t"
exchange "${B}" "${A}"
${CLICKHOUSE_CLIENT} -q "SELECT s FROM ${A}.t"

echo "-- a row policy for the user on a table name of either database"
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY ${POLICY} ON ${B}.t USING s = 'b' TO ${USER}"
exchange "${A}" "${B}"
exchange "${B}" "${A}"
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY ${POLICY} ON ${B}.t"
exchange "${A}" "${B}"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${A}; DROP DATABASE ${B}; DROP USER ${USER}"
