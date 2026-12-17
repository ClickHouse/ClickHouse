#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `Values` format evaluates expressions found in the data, including subqueries. A direct `SELECT` from a
# `FileLog` table must parse its files with the context of the query, so a subquery planted in a file is checked
# against the grants of the reader rather than run with the full access of the global context.

# A user and a file in `user_files` are global names, and the flaky check runs several copies of one
# test at once, so they carry the pid as well as the unique name.
NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
USER="low_${NAME}"
FILE="${NAME}.values"
SECRET="${CLICKHOUSE_DATABASE}.secret_${NAME}"
TABLE="${CLICKHOUSE_DATABASE}.fl_${NAME}"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${SECRET} (k UInt64, v String) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${SECRET} VALUES (1, 'victim_secret')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${USER}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${TABLE} TO ${USER}"
${CLICKHOUSE_CLIENT} -q "GRANT READ, WRITE ON FILE TO ${USER}"

echo "-- the user cannot read the secret table directly"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "SELECT * FROM ${SECRET}" 2>&1 | grep -qF "(ACCESS_DENIED)" && echo "ACCESS_DENIED"

echo "-- an expression that needs no grants is still evaluated"
echo "('k1', concat('a', 'b'))" > "${USER_FILES_PATH:?}/${FILE}"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "CREATE TABLE ${TABLE} (k String, v String) ENGINE = FileLog('${FILE}', 'Values')"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "SELECT k, v FROM ${TABLE} SETTINGS stream_like_engine_allow_direct_select = 1"

echo "-- a subquery planted in the file is checked against the grants of the reader"
echo "('k2', (SELECT arrayStringConcat(groupArray(v), '|') FROM ${SECRET}))" >> "${USER_FILES_PATH:?}/${FILE}"
output=$(${CLICKHOUSE_CLIENT} --user "${USER}" -q "SELECT k, v FROM ${TABLE} SETTINGS stream_like_engine_allow_direct_select = 1" 2>&1)
grep -qF "(ACCESS_DENIED)" <<< "${output}" && echo "ACCESS_DENIED"
grep -qF "victim_secret" <<< "${output}" && echo "LEAKED"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${TABLE}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE ${SECRET}"
${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}"
rm -f "${USER_FILES_PATH:?}/${FILE}"
