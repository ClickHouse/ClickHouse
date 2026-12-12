#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Fast tests don't build external libraries (SQLite)

# Every SQLite connection is hardened (`hardenSQLiteConnection`): the schema of the database file may not use functions
# or virtual tables with side effects (`trusted_schema` is off), the SQL that runs on a connection may only read (or, on
# a write connection, insert, create tables and run transactions), extensions cannot be loaded, and values are limited
# to 256 MiB. Views, generated columns and schema introspection keep working.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite"
DB_PATH="${USER_FILES_PATH}/${DB_NAME}"
OUTPUT_DB_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_output.sqlite"
STDOUT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stdout"
STDERR_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stderr"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_trigger_insert"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_trigger_delete"
    rm -f "${DB_PATH}" "${OUTPUT_DB_PATH}" "${STDOUT_FILE}" "${STDERR_FILE}"
}
trap cleanup EXIT
cleanup

sqlite3 "${DB_PATH}" "
CREATE TABLE t (x INTEGER, s TEXT);
INSERT INTO t VALUES (1, 'a'), (2, 'b');
CREATE TABLE g (a INTEGER, b INTEGER GENERATED ALWAYS AS (a + 1) STORED, c INTEGER GENERATED ALWAYS AS (abs(a) * 2) VIRTUAL);
INSERT INTO g (a) VALUES (5);
CREATE VIEW v_plain AS SELECT x, CAST(upper(s) AS TEXT) AS u, CAST(printf('%03d', x) AS TEXT) AS p FROM t;
CREATE VIEW v_random AS SELECT x, CAST(length(randomblob(4)) AS INTEGER) AS n, CAST(typeof(random()) AS TEXT) AS r FROM t;
CREATE VIEW v_json AS SELECT CAST(value AS INTEGER) AS value FROM json_each('[1, 2]');
CREATE VIEW v_pragma AS SELECT name FROM pragma_table_info('t');
CREATE TABLE trigger_insert (x INTEGER);
CREATE TABLE trigger_log (x INTEGER);
CREATE TRIGGER trigger_insert_logs AFTER INSERT ON trigger_insert BEGIN INSERT INTO trigger_log VALUES (new.x); END;
CREATE TABLE trigger_delete (x INTEGER);
CREATE TRIGGER trigger_delete_deletes AFTER INSERT ON trigger_delete BEGIN DELETE FROM t; END;
"
chmod ugo+rw "${DB_PATH}"

# Prints the result, `OK` for an empty result, or the error code with the reason reported by SQLite.
function run()
{
    "$@" > "${STDOUT_FILE}" 2> "${STDERR_FILE}"
    local status=$?
    if grep -q -F 'DB::Exception' "${STDERR_FILE}"; then
        local code reason
        code=$(grep -o -E '\((SQLITE_ENGINE_ERROR|INCORRECT_QUERY|PATH_ACCESS_DENIED|BAD_ARGUMENTS)\)' "${STDERR_FILE}" | head -n1 | tr -d '()')
        reason=$(grep -o -E 'not authorized|unsafe use of virtual table|no such function: load_extension|string or blob too big' "${STDERR_FILE}" | head -n1)
        echo "${code}: ${reason}"
    elif [[ ${status} -ne 0 ]]; then
        echo "exit status ${status}"
        cat "${STDERR_FILE}"
    elif [[ ! -s "${STDOUT_FILE}" ]]; then
        echo 'OK'
    else
        cat "${STDOUT_FILE}"
    fi
}

echo '-- views and generated columns stay readable'
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', 'v_plain') ORDER BY x"
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', 'v_random') ORDER BY x"
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', 'v_json') ORDER BY value"
run ${CLICKHOUSE_CLIENT} --query "SELECT a, b, c FROM sqlite('${DB_NAME}', 'g')"

echo '-- a view that uses a pragma function is refused'
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', 'v_pragma')"

echo '-- query: reads and schema introspection work'
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', query('WITH RECURSIVE r(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r')) ORDER BY n"
run ${CLICKHOUSE_CLIENT} --query "SELECT name FROM sqlite('${DB_NAME}', query('SELECT name FROM pragma_table_info(''t'')')) ORDER BY name"

echo '-- query: extension loading and huge values are refused'
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', query('SELECT load_extension(''x'') AS e'))"
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', query('SELECT length(zeroblob(300000000)) AS n'))"

echo '-- insert: a trigger of the file may insert'
run ${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_trigger_insert (x Nullable(Int64)) ENGINE = SQLite('${DB_NAME}', 'trigger_insert')"
run ${CLICKHOUSE_CLIENT} --query "INSERT INTO t_trigger_insert VALUES (9)"
run ${CLICKHOUSE_CLIENT} --query "SELECT * FROM sqlite('${DB_NAME}', 'trigger_log')"

echo '-- insert: a trigger of the file may not delete, and nothing is inserted'
run ${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_trigger_delete (x Nullable(Int64)) ENGINE = SQLite('${DB_NAME}', 'trigger_delete')"
run ${CLICKHOUSE_CLIENT} --query "INSERT INTO t_trigger_delete VALUES (1)"
run ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM sqlite('${DB_NAME}', 'trigger_delete')"
run ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM sqlite('${DB_NAME}', 't')"

echo '-- the SQLite format, from a file and from memory'
run ${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('${DB_PATH}', SQLite, 'x Nullable(Int64), u Nullable(String), p Nullable(String)') ORDER BY x SETTINGS input_format_sqlite_table_name = 'v_plain'"
run ${CLICKHOUSE_LOCAL} --input-format SQLite --structure 'x Nullable(Int64), u Nullable(String), p Nullable(String)' --input_format_sqlite_table_name 'v_plain' --query "SELECT * FROM table ORDER BY x" < "${DB_PATH}"
run ${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('${DB_PATH}', SQLite, 'name Nullable(String)') SETTINGS input_format_sqlite_table_name = 'v_pragma'"
run ${CLICKHOUSE_LOCAL} --input-format SQLite --structure 'name Nullable(String)' --input_format_sqlite_table_name 'v_pragma' --query "SELECT * FROM table" < "${DB_PATH}"

echo '-- the SQLite format: write and read back'
${CLICKHOUSE_LOCAL} --query "SELECT number AS n FROM numbers(3) FORMAT SQLite" > "${OUTPUT_DB_PATH}"
run ${CLICKHOUSE_LOCAL} --input-format SQLite --structure 'n Nullable(Int64)' --query "SELECT * FROM table ORDER BY n" < "${OUTPUT_DB_PATH}"
