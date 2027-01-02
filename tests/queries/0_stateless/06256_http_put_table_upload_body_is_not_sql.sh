#!/usr/bin/env bash

# An HTTP PUT upload never reads its body as SQL, also with `allow_settings_after_format_in_insert = 1`.
# A request prints the HTTP status and the X-ClickHouse-Exception-Code header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
DB1="${CLICKHOUSE_DATABASE_1}"
HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        DROP DATABASE IF EXISTS ${DB1};
        DROP TABLE IF EXISTS put_body_sync, put_body_async, put_body_gz, put_body_names, put_body_redirect,
            put_body_defer, put_body_expect, put_body_create, put_body_default;"
    rm -f "$HEADERS"
}
cleanup
trap cleanup EXIT

# put <path and query> [curl arguments]: the body comes from stdin.
function put()
{
    local url=$1 status code
    shift
    status=$(${CLICKHOUSE_CURL} -sS -o /dev/null -D "$HEADERS" -w '%{http_code}' -X PUT --data-binary @- "$@" "${BASE_URL}/${url}")
    code=$(grep -i '^X-ClickHouse-Exception-Code:' "$HEADERS" | tr -d '\r' | awk '{print $2}')
    echo "${status} ${code:--}"
}

function rows()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT groupArray(s) FROM (SELECT s FROM ${DB}.$1 ORDER BY s)"
}

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${DB1};
    CREATE TABLE ${DB1}.put_body_redirect (s String) ENGINE = Memory;
    CREATE TABLE put_body_sync (s String) ENGINE = Memory;
    CREATE TABLE put_body_async (s String) ENGINE = Memory;
    CREATE TABLE put_body_gz (s String) ENGINE = Memory;
    CREATE TABLE put_body_names (settings String, v String) ENGINE = Memory;
    CREATE TABLE put_body_redirect (s String) ENGINE = Memory;
    CREATE TABLE put_body_defer (s String) ENGINE = Memory;
    CREATE TABLE put_body_expect (s String) ENGINE = Memory;
    CREATE TABLE put_body_create (s String) ENGINE = Memory;
    CREATE TABLE put_body_default (s String) ENGINE = Memory;"

S='allow_settings_after_format_in_insert=1&async_insert=0'
B='SETTINGS max_threads = 1\nrow2\n'

echo "-- sync"
printf '%b' "$B" | put "${DB}/put_body_sync.LineAsString?$S"
rows put_body_sync

echo "-- async"
printf '%b' "$B" | put "${DB}/put_body_async.LineAsString?allow_settings_after_format_in_insert=1&async_insert=1&wait_for_async_insert=1"
rows put_body_async

echo "-- compressed"
printf '%b' "$B" | gzip -c | put "${DB}/put_body_gz.LineAsString.gz?$S"
rows put_body_gz

echo "-- CSVWithNames with the column name settings"
printf 'settings,v\na,b\n' | put "${DB}/put_body_names.CSVWithNames?$S"
${CLICKHOUSE_CLIENT} -q "SELECT groupArray((settings, v)) FROM put_body_names"

echo "-- SETTINGS database in the body of an unqualified upload"
printf "SETTINGS database = '%s'\nrowR\n" "$DB1" | put "put_body_redirect.LineAsString?database=${DB}&http_allow_table_as_file=1&$S"
${CLICKHOUSE_CLIENT} -q "
    SELECT (SELECT groupArray(s) FROM (SELECT s FROM ${DB}.put_body_redirect ORDER BY s)) = ['SETTINGS database = \'${DB1}\'', 'rowR'],
        (SELECT count() FROM ${DB1}.put_body_redirect)"

echo "-- X-ClickHouse-100-Continue: defer"
printf '%b' "$B" | put "${DB}/put_body_defer.LineAsString?$S" -H 'X-ClickHouse-100-Continue: defer'
rows put_body_defer

echo "-- X-ClickHouse-100-Continue: defer with Expect: 100-continue"
printf '%b' "$B" | put "${DB}/put_body_expect.LineAsString?$S" -H 'X-ClickHouse-100-Continue: defer' -H 'Expect: 100-continue'
rows put_body_expect

echo "-- create mode, existing table"
printf '%b' "$B" | put "${DB}/put_body_create.LineAsString?$S&http_put_create_table_with_inferred_schema_if_not_exists=1"
rows put_body_create

echo "-- default parser settings"
printf 'SETTINGS max_threads = 1\n' | put "${DB}/put_body_default.LineAsString?async_insert=0"
printf ';DROP TABLE x\n' | put "${DB}/put_body_default.LineAsString?async_insert=0"
rows put_body_default
