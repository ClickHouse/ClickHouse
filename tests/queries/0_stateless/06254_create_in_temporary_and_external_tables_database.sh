#!/usr/bin/env bash

# CREATE in the database of temporary tables is refused for every user and route and leaves no table;
# the temporary tables of a session keep working.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
CR="http_put_create_table_with_inferred_schema_if_not_exists=1"
R=_temporary_and_external_tables
# Table names in the shared database must be unique per run.
P="tmp_db_${CLICKHOUSE_DATABASE}"
TE="tmp_db_te_${CLICKHOUSE_DATABASE}"
RO1="tmp_db_ro1_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${TE}, ${RO1}"
    rm -f "$HEADERS"
}
cleanup
trap cleanup EXIT

# Prints the HTTP status and the X-ClickHouse-Exception-Code header, or '-' without it.
# The bare base URL: a readonly user cannot change the settings that CLICKHOUSE_URL carries.
function http()
{
    local status code
    status=$(${CLICKHOUSE_CURL} -sS -o /dev/null -D "$HEADERS" -w '%{http_code}' "$@") || { echo "curl failed"; return; }
    code=$(grep -i '^X-ClickHouse-Exception-Code:' "$HEADERS" | tr -d '\r' | awk '{print $2}')
    echo "${status} ${code:--}"
}

# The stateless config requires TABLE ENGINE grants; without them the request would stop before the check under test.
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${TE} IDENTIFIED WITH no_password;
    CREATE USER ${RO1} IDENTIFIED WITH no_password SETTINGS readonly = 1, ${CR};
    GRANT TABLE ENGINE ON * TO ${TE}, ${RO1};"

echo -n "put te: "; http -X PUT -H 'Content-Type: text/csv' --data-binary $'1\n' "${BASE_URL}/${R}/${P}_put_te.CSV?user=${TE}&${CR}"
echo -n "put readonly: "; http -X PUT -H 'Content-Type: text/csv' --data-binary $'1\n' "${BASE_URL}/${R}/${P}_put_ro1.CSV?user=${RO1}"
echo -n "put default: "; http -X PUT -H 'Content-Type: text/csv' --data-binary $'1\n' "${BASE_URL}/${R}/${P}_put_adm.CSV?${CR}"
echo -n "post te: "; http --data-binary "CREATE TABLE ${R}.${P}_post_te (a Int32) ENGINE = Memory" "${BASE_URL}/?user=${TE}"
echo -n "post readonly: "; http --data-binary "CREATE TABLE ${R}.${P}_post_ro1 (a Int32) ENGINE = Memory" "${BASE_URL}/?user=${RO1}"
echo -n "get te: "; http -G --data-urlencode "query=CREATE TABLE ${R}.${P}_get_te (a Int32) ENGINE = Memory" "${BASE_URL}/?user=${TE}"
echo -n "current database: "; http --data-binary "CREATE TABLE ${P}_curdb (a Int32) ENGINE = Memory" "${BASE_URL}/?user=${TE}&database=${R}"
echo -n "native view: "; ${CLICKHOUSE_CLIENT} -q "CREATE VIEW ${R}.${P}_view AS SELECT 1" 2>&1 | grep -m1 -oF '(DATABASE_ACCESS_DENIED)' || echo OK

for t in put_te put_ro1 put_adm post_te post_ro1 get_te curdb view; do
    ${CLICKHOUSE_CLIENT} -q "EXISTS TABLE ${R}.\`${P}_${t}\`"
done

echo "-- PUT into a temporary table of the session"
S="${CLICKHOUSE_DATABASE}_tmp_db"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/?session_id=${S}" --data-binary "CREATE TEMPORARY TABLE tt (c1 Nullable(Int64))"
# Without the temporary table, create mode would try the reserved database and be refused.
http -X PUT -H 'Content-Type: text/csv' --data-binary $'7\n' "${BASE_URL}/tt.CSV?session_id=${S}&session_check=1&database=${R}&${CR}"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/?session_id=${S}&session_check=1&close_session=1" --data-binary "SELECT c1 FROM tt"
