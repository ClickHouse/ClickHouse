#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created with `CREATE TABLE ... AS view(...)` or `viewExplain(...)` creates its storage on the first access, with
# the global context. That must not analyze or explain the query with the global access rights, which would evaluate
# constant expressions, such as `dictGet`, the user has no access to, and disclose their values in an error or a plan.

db_s="${CLICKHOUSE_DATABASE}_s"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
secret="SECRET_${CLICKHOUSE_TEST_UNIQUE_NAME}"
dict_get="dictGetString('${db_s}.dict', 'secret', toUInt64(1))"
collection="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
    ${CLICKHOUSE_CLIENT} --query "DROP NAMED COLLECTION IF EXISTS ${collection}"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db_s}"
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} <<EOF
CREATE DATABASE ${db_s};
CREATE TABLE ${db_s}.src (id UInt64, secret String) ENGINE = Memory;
INSERT INTO ${db_s}.src VALUES (1, '${secret}');
CREATE DICTIONARY ${db_s}.dict (id UInt64, secret String DEFAULT '')
    PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB '${db_s}')) LAYOUT(HASHED()) LIFETIME(0);
CREATE USER ${user};
GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
EOF

output=""

# Prints the error code names only. The whole output is kept, to check at the end that the secret is not in it.
run_as_user()
{
    local result
    result=$(${CLICKHOUSE_CLIENT} --user "${user}" --query "$1" 2>&1)
    output+="${result}"
    echo "${result}" | grep -o -m1 -E "\(([A-Z_]+)\)" | tr -d '()'
}

echo "-- dictGet directly"
run_as_user "SELECT ${dict_get}"

echo "-- view with columns"
run_as_user "CREATE TABLE v (leak UInt64) AS view(SELECT toUInt64(concat('x', ${dict_get})) AS leak)"
run_as_user "SELECT * FROM v"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE v"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE v"
run_as_user "SELECT * FROM v"

echo "-- view with columns converted from the query"
run_as_user "CREATE TABLE v_ok (x String) AS view(SELECT number AS x FROM numbers(3))"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT x, toTypeName(x) FROM v_ok ORDER BY x"

echo "-- view with a Nullable result of a join converted to the declared column, also after the table is loaded again"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE v_join (x UInt8) AS view(
        SELECT r.dummy AS x FROM system.one AS l LEFT JOIN system.one AS r ON l.dummy = r.dummy SETTINGS join_use_nulls = 1)"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM v_join"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE v_join"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE v_join"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM v_join"

echo "-- the virtual columns: a column of the query of the same name, or the name of the table"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE v_virtual_body (x UInt8) AS view(SELECT toUInt8(1) AS x, 'body' AS _table)"
${CLICKHOUSE_CLIENT} --query "SELECT x, _table FROM v_virtual_body"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE v_virtual_declared (x UInt8, _table String) AS view(SELECT toUInt8(1) AS x)"
${CLICKHOUSE_CLIENT} --query "SELECT x, _table FROM v_virtual_declared"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE v_virtual_none (x UInt8) AS view(SELECT toUInt8(1) AS x)"
${CLICKHOUSE_CLIENT} --query "SELECT x, _table, _database = currentDatabase() FROM v_virtual_none"
${CLICKHOUSE_CLIENT} --query "DROP TABLE v_virtual_body"
${CLICKHOUSE_CLIENT} --query "DROP TABLE v_virtual_declared"
${CLICKHOUSE_CLIENT} --query "DROP TABLE v_virtual_none"

echo "-- viewExplain"
run_as_user "CREATE TABLE e (explain String) AS viewExplain('EXPLAIN', 'actions = 1', (SELECT ${dict_get} AS leak))"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS e"
run_as_user "CREATE TABLE e AS viewExplain('EXPLAIN', 'actions = 1', (SELECT ${dict_get} AS leak))"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS e"
# Nested in a table function that can be persisted.
run_as_user "CREATE TABLE e (explain String) AS remote('127.0.0.1', viewExplain('EXPLAIN', 'actions = 1', (SELECT ${dict_get} AS leak)))"
# In the query of a persisted `view`, at the position of a table function as well.
run_as_user "CREATE TABLE e (explain String) AS view(SELECT * FROM viewExplain('EXPLAIN', 'actions = 1', (SELECT ${dict_get} AS leak)))"
# And as the value of a named argument of a table function or of a table engine.
${CLICKHOUSE_CLIENT} --query "CREATE NAMED COLLECTION ${collection} AS addresses_expr = '127.0.0.1:${CLICKHOUSE_PORT_TCP}', user = 'default'"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE e (x UInt8) AS remote(${collection}, database = viewIfPermitted(SELECT 1 AS x ELSE null('x UInt8')))" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE e (explain String) ENGINE = Remote(${collection}, database = viewExplain('EXPLAIN', '', (SELECT 1)))" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
# Elsewhere a function of this name is an ordinary function, e.g. a SQL UDF, so the table is created.
${CLICKHOUSE_CLIENT} --user "${user}" --query "CREATE TABLE e_function (x UInt16) AS view(SELECT viewExplain(1) AS x)" && echo "OK"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS e_function"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT count() > 0 FROM (EXPLAIN SELECT 1)"
# A table created with `viewExplain` before such tables were refused cannot be read any more.
dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"
mkdir -p "${dir}/metadata/d"
echo "ATTACH DATABASE d ENGINE = Ordinary" > "${dir}/metadata/d.sql"
echo "ATTACH TABLE e (explain String) AS viewExplain('EXPLAIN', '', (SELECT 1))" > "${dir}/metadata/d/e.sql"
${CLICKHOUSE_LOCAL} --path "${dir}" --query "SELECT * FROM d.e" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
rm -rf "${dir}"

echo "-- the secret in the output:"
echo "${output}" | grep -c "${secret}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS v"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS v_ok"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS v_join"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS e"
