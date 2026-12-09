#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Fast tests don't build external libraries (SQLite)

# The `query(...)` argument of `sqlite` and of the `SQLite` engine is passed to SQLite as is, but it is
# always wrapped into `SELECT ... FROM (<query>) AS __subquery` and only the first statement is compiled.
# So neither `ATTACH DATABASE` nor `VACUUM INTO` can run through it, and the database file stays the only
# file SQLite opens: nothing is read or written outside of `user_files`. The test uses the server, because
# `clickhouse-local` does not check the path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite"
DB_PATH="${USER_FILES_PATH}/${DB_NAME}"
# Both are outside of `user_files`. Absolute, because SQLite resolves a relative path against the server's working directory.
OUTSIDE_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)
ESCAPE_PATH="${OUTSIDE_DIR}/${CLICKHOUSE_TEST_UNIQUE_NAME}_escape.sqlite"
OUTSIDE_DB_PATH="${OUTSIDE_DIR}/${CLICKHOUSE_TEST_UNIQUE_NAME}_outside.sqlite"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_escape_engine"
    rm -f "${DB_PATH}" "${ESCAPE_PATH}" "${OUTSIDE_DB_PATH}"
}
trap cleanup EXIT
cleanup

sqlite3 "${DB_PATH}" 'CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1);'
chmod ugo+rw "${DB_PATH}"
sqlite3 "${OUTSIDE_DB_PATH}" "CREATE TABLE secret (s TEXT); INSERT INTO secret VALUES ('outside');"
chmod ugo+r "${OUTSIDE_DB_PATH}"

# Prints the first line of the result, `OK` for an empty result, or the error code.
function run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --describe_compact_output 1 --query "$1" 2>&1)
    if [[ "${output}" == *"DB::Exception"* ]]; then
        echo "${output}" | sed -n 's/.*(\([A-Z_]*\)) (version.*/\1/p' | head -n1
    elif [[ -z "${output}" ]]; then
        echo 'OK'
    else
        echo "${output}" | head -n1
    fi
}

TAIL_VACUUM="SELECT 1 AS c); VACUUM INTO ''${ESCAPE_PATH}''; SELECT * FROM (SELECT 1"
TAIL_ATTACH="SELECT 1 AS c); ATTACH DATABASE ''${OUTSIDE_DB_PATH}'' AS o; SELECT * FROM (SELECT 1"

echo '-- baseline'
run "SELECT x FROM sqlite('${DB_NAME}', 't')"

echo '-- VACUUM INTO as the whole query'
run "SELECT * FROM sqlite('${DB_NAME}', query('VACUUM INTO ''${ESCAPE_PATH}'''))"
run "DESCRIBE TABLE sqlite('${DB_NAME}', query('VACUUM INTO ''${ESCAPE_PATH}'''))"

echo '-- VACUUM INTO after closing the wrapping subquery: only the first statement runs'
run "SELECT * FROM sqlite('${DB_NAME}', query('${TAIL_VACUUM}'))"
run "DESCRIBE TABLE sqlite('${DB_NAME}', query('${TAIL_VACUUM}'))"

echo '-- ATTACH as the whole query, and after closing the wrapping subquery'
run "SELECT * FROM sqlite('${DB_NAME}', query('ATTACH DATABASE ''${OUTSIDE_DB_PATH}'' AS o'))"
run "SELECT * FROM sqlite('${DB_NAME}', query('${TAIL_ATTACH}'))"

echo '-- the attached database is not visible'
run "SELECT * FROM sqlite('${DB_NAME}', query('SELECT s FROM o.secret'))"

echo '-- the engine with a query'
run "CREATE TABLE t_escape_engine ENGINE = SQLite('${DB_NAME}', query('VACUUM INTO ''${ESCAPE_PATH}'''))"
run "CREATE TABLE t_escape_engine (c Int64) ENGINE = SQLite('${DB_NAME}', query('${TAIL_VACUUM}'))"
run "SELECT c FROM t_escape_engine"

echo '-- the file outside of user_files was not created'
if [[ -e "${ESCAPE_PATH}" ]]; then echo 'created'; else echo 'not created'; fi
