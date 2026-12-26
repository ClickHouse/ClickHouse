#!/usr/bin/env bash

# A CONST constraint on `default_format` or `implicit_table_at_top_level` does not refuse an HTTP PUT upload,
# as it does not refuse the same INSERT sent by POST.
# A request prints the HTTP status and the X-ClickHouse-Exception-Code header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
U_DF="put_const_df_${DB}"
U_ITL="put_const_itl_${DB}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U_DF}, ${U_ITL}; DROP TABLE IF EXISTS put_const_t;"
    rm -f "$HEADERS"
}
cleanup
trap cleanup EXIT

# req <method> <path and query> <body>
function req()
{
    local status code
    status=$(${CLICKHOUSE_CURL} -sS -o /dev/null -D "$HEADERS" -w '%{http_code}' -X "$1" --data-binary "$3" "${BASE_URL}/$2")
    code=$(grep -i '^X-ClickHouse-Exception-Code:' "$HEADERS" | tr -d '\r' | awk '{print $2}')
    echo "${status}${code:+ $code}"
}

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE put_const_t (a Int32, b Int32) ENGINE = Memory;
    CREATE USER ${U_DF} IDENTIFIED WITH no_password SETTINGS default_format = 'TSV' CONST;
    CREATE USER ${U_ITL} IDENTIFIED WITH no_password SETTINGS implicit_table_at_top_level = '' CONST;
    GRANT INSERT ON ${DB}.put_const_t TO ${U_DF}, ${U_ITL};"

echo "-- default_format CONST: PUT, POST"
req PUT "${DB}/put_const_t.CSV?user=${U_DF}&async_insert=0" '51,1'
req POST "?user=${U_DF}&async_insert=0&query=INSERT+INTO+${DB}.put_const_t+FORMAT+CSV" '52,1'
echo "-- implicit_table_at_top_level CONST: PUT, POST"
req PUT "${DB}/put_const_t.CSV?user=${U_ITL}&async_insert=0" '53,1'
req POST "?user=${U_ITL}&async_insert=0&query=INSERT+INTO+${DB}.put_const_t+FORMAT+CSV" '54,1'
echo "-- the constraint still refuses default_format in the URL"
req PUT "${DB}/put_const_t.CSV?user=${U_DF}&default_format=CSV&async_insert=0" '55,1'
${CLICKHOUSE_CLIENT} -q "SELECT a FROM put_const_t ORDER BY a"
