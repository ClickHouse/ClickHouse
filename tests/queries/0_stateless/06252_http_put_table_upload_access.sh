#!/usr/bin/env bash

# Access checks of an HTTP PUT upload to an existing table: readonly and allow_ddl from the user's settings,
# column grants, roles and sessions, authentication, database name hints.
# A request prints the HTTP status and the X-ClickHouse-Exception-Code header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
# A database that does not exist, with a name one character away from the test database.
ABSENT="x${DB:1}"
HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
RESPONSE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.response"

U="_${DB}"
R_INS="put_acl_r_ins${U}"
R_NONE="put_acl_r_none${U}"
S1="put_acl_tmp${U}"
S2="put_acl_role${U}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        DROP USER IF EXISTS put_acl_ro1${U}, put_acl_ro2${U}, put_acl_noddl${U}, put_acl_col${U}, put_acl_nodef${U},
            put_acl_nodef2${U}, put_acl_def${U}, put_acl_pw${U}, put_acl_none${U};
        DROP ROLE IF EXISTS ${R_INS}, ${R_NONE};
        DROP TABLE IF EXISTS put_acl_tr, put_acl_t, put_acl_t2, put_acl_tl, put_acl_tw, put_acl_td, put_acl_tm, put_acl_te, put_acl_ta;"
    rm -f "$HEADERS" "$RESPONSE"
}
cleanup
trap cleanup EXIT

# req <method> <path and query> <body> [curl arguments]
function req()
{
    local method=$1 url=$2 body=$3 status code
    shift 3
    status=$(${CLICKHOUSE_CURL} -sS -o "$RESPONSE" -D "$HEADERS" -w '%{http_code}' -X "$method" --data-binary "$body" "$@" "${BASE_URL}/${url}")
    code=$(grep -i '^X-ClickHouse-Exception-Code:' "$HEADERS" | tr -d '\r' | awk '{print $2}')
    echo "${status}${code:+ $code}"
}

# Whether the last response names the test database.
function names_db()
{
    grep -qF "${DB}" "$RESPONSE" && echo true || echo false
}

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE put_acl_tr (a Int32, b Int32) ENGINE = Memory;
    CREATE TABLE put_acl_t (a Int32, b Int32) ENGINE = Memory;
    CREATE TABLE put_acl_t2 (a Int32, b Int32) ENGINE = Memory;
    CREATE TABLE put_acl_tl (a Int32, b Int32) ENGINE = Memory;
    CREATE TABLE put_acl_tw (a Int32, b Int32) ENGINE = Memory;
    CREATE TABLE put_acl_td (a Int32, b Int32 DEFAULT 7) ENGINE = Memory;
    CREATE TABLE put_acl_tm (a Int32, b Int32 MATERIALIZED a * 2) ENGINE = Memory;
    CREATE TABLE put_acl_te (a Int32, b Int32 EPHEMERAL) ENGINE = Memory;
    CREATE TABLE put_acl_ta (a Int32, b Int32 ALIAS a * 2) ENGINE = Memory;

    CREATE USER put_acl_ro1${U} IDENTIFIED WITH no_password SETTINGS readonly = 1, async_insert = 0;
    CREATE USER put_acl_ro2${U} IDENTIFIED WITH no_password SETTINGS readonly = 2, async_insert = 0;
    CREATE USER put_acl_noddl${U} IDENTIFIED WITH no_password SETTINGS allow_ddl = 0;
    GRANT INSERT ON ${DB}.* TO put_acl_ro1${U}, put_acl_ro2${U}, put_acl_noddl${U};
    GRANT CREATE TEMPORARY TABLE ON *.* TO put_acl_ro2${U};
    GRANT TABLE ENGINE ON * TO put_acl_ro2${U};

    CREATE USER put_acl_col${U} IDENTIFIED WITH no_password;
    GRANT INSERT(a) ON ${DB}.put_acl_t TO put_acl_col${U};
    GRANT INSERT(a) ON ${DB}.put_acl_td TO put_acl_col${U};
    GRANT INSERT(a) ON ${DB}.put_acl_tm TO put_acl_col${U};
    GRANT INSERT(a) ON ${DB}.put_acl_te TO put_acl_col${U};
    GRANT INSERT(a) ON ${DB}.put_acl_ta TO put_acl_col${U};
    GRANT INSERT(a, b) ON ${DB}.put_acl_t2 TO put_acl_col${U};

    CREATE ROLE ${R_INS}, ${R_NONE};
    GRANT INSERT ON ${DB}.put_acl_tl TO ${R_INS};
    CREATE USER put_acl_nodef${U}, put_acl_nodef2${U}, put_acl_def${U} IDENTIFIED WITH no_password;
    GRANT ${R_INS}, ${R_NONE} TO put_acl_nodef${U}, put_acl_nodef2${U}, put_acl_def${U};
    SET DEFAULT ROLE NONE TO put_acl_nodef${U}, put_acl_nodef2${U};
    SET DEFAULT ROLE ${R_INS} TO put_acl_def${U};

    CREATE USER put_acl_pw${U} IDENTIFIED WITH sha256_password BY 'secret';
    GRANT INSERT ON ${DB}.put_acl_tw TO put_acl_pw${U};
    CREATE USER put_acl_none${U} IDENTIFIED WITH no_password;"

echo "-- readonly = 1 and readonly = 2 in the user's settings refuse the upload"
req PUT "${DB}/put_acl_tr.CSV?user=put_acl_ro1${U}" '1,1'
req PUT "${DB}/put_acl_tr.CSV?user=put_acl_ro2${U}" '1,1'
echo "-- allow_ddl = 0 does not refuse it"
req PUT "${DB}/put_acl_tr.CSV?user=put_acl_noddl${U}&async_insert=0" '13,1'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM put_acl_tr"

echo "-- readonly = 2 uploads to a temporary table of its session"
req POST "?user=put_acl_ro2${U}&session_id=${S1}" 'CREATE TEMPORARY TABLE tt (a Int32, b Int32)'
req PUT "tt.CSV?user=put_acl_ro2${U}&session_id=${S1}" '1,2'
${CLICKHOUSE_CURL} -sS "${BASE_URL}/?user=put_acl_ro2${U}&session_id=${S1}&close_session=1" --data-binary 'SELECT count() FROM tt'

for ai in 0 1
do
    echo "-- column grants, async_insert = ${ai}"
    ${CLICKHOUSE_CLIENT} -q "TRUNCATE TABLE put_acl_t; TRUNCATE TABLE put_acl_td; TRUNCATE TABLE put_acl_tm; TRUNCATE TABLE put_acl_te; TRUNCATE TABLE put_acl_ta; TRUNCATE TABLE put_acl_t2"
    A="user=put_acl_col${U}&async_insert=${ai}&wait_for_async_insert=1"
    echo "-- the upload inserts all insertable columns: INSERT(a) is not enough"
    req PUT "${DB}/put_acl_t.CSV?${A}" '1,2'
    req PUT "${DB}/put_acl_t.CSVWithNames?${A}&input_format_with_names_use_header=1" $'a\n1'
    req PUT "${DB}/put_acl_t.JSONEachRow?${A}" '{"a":1}'
    req PUT "${DB}/put_acl_td.CSV?${A}" '1'
    echo "-- MATERIALIZED, EPHEMERAL and ALIAS columns are not inserted"
    req PUT "${DB}/put_acl_tm.CSV?${A}" '1'
    req PUT "${DB}/put_acl_te.CSV?${A}" '1'
    req PUT "${DB}/put_acl_ta.CSV?${A}" '1'
    echo "-- grants on all columns are enough"
    req PUT "${DB}/put_acl_t2.CSV?${A}" '1,2'
    echo "-- POST: with and without a column list"
    req POST "?${A}&query=INSERT+INTO+${DB}.put_acl_t(a)+FORMAT+CSV" '5'
    req POST "?${A}&query=INSERT+INTO+${DB}.put_acl_t+FORMAT+CSV" '6,6'
    ${CLICKHOUSE_CLIENT} -q "SELECT (SELECT count() FROM put_acl_t), (SELECT count() FROM put_acl_td), (SELECT count() FROM put_acl_tm), (SELECT count() FROM put_acl_te), (SELECT count() FROM put_acl_ta), (SELECT count() FROM put_acl_t2)"
done

echo "-- roles: no default role, then role=, then no role again"
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef${U}&async_insert=0" '2,1'
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef${U}&role=${R_INS}&async_insert=0" '3,1'
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef${U}&async_insert=0" '4,1'
echo "-- default role, then role= replaces it"
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_def${U}&async_insert=0" '5,1'
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_def${U}&role=${R_NONE}&async_insert=0" '6,1'
echo "-- a role that is not granted"
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_col${U}&role=${R_INS}&async_insert=0" '7,1'
echo "-- SET ROLE in a session applies to an upload in that session"
req POST "?user=put_acl_nodef${U}&session_id=${S2}" "SET ROLE ${R_INS}"
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef${U}&session_id=${S2}&async_insert=0" '8,1'
echo "-- another user does not get that session"
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef2${U}&session_id=${S2}&session_check=1&async_insert=0" '9,1'
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef2${U}&session_id=${S2}&close_session=1&async_insert=0" '10,1'
req PUT "${DB}/put_acl_tl.CSV?user=put_acl_nodef${U}&session_id=${S2}&session_check=1&close_session=1&async_insert=0" '11,1'
${CLICKHOUSE_CLIENT} -q "SELECT a FROM put_acl_tl ORDER BY a"

echo "-- authentication: headers or URL parameters, not both"
req PUT "${DB}/put_acl_tw.CSV?async_insert=0" '1,1' -H "X-ClickHouse-User: put_acl_pw${U}" -H 'X-ClickHouse-Key: secret'
req PUT "${DB}/put_acl_tw.CSV?user=put_acl_pw${U}&password=secret&async_insert=0" '1,1'
req PUT "${DB}/put_acl_tw.CSV?user=put_acl_pw${U}&password=secret&async_insert=0" '2,1' -H "X-ClickHouse-User: put_acl_pw${U}" -H 'X-ClickHouse-Key: secret'
echo "-- a wrong password fails the same way whether the table and the database exist or not"
req PUT "${DB}/put_acl_tw.CSV?user=put_acl_pw${U}&password=wrong&async_insert=0" '3,1'
req PUT "${DB}/put_acl_tw_missing.CSV?user=put_acl_pw${U}&password=wrong&async_insert=0" '3,1'
req PUT "${ABSENT}/put_acl_tw.CSV?user=put_acl_pw${U}&password=wrong&async_insert=0" '3,1'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM put_acl_tw"

echo "-- unknown database: PUT names no similar database, POST names it only to a user who can see it"
req PUT "${ABSENT}/put_acl_tw.CSV?async_insert=0" '1,1'
names_db
req PUT "${ABSENT}/put_acl_tw.CSV?user=put_acl_none${U}&async_insert=0" '1,1'
names_db
req POST "?query=INSERT+INTO+${ABSENT}.put_acl_tw+FORMAT+CSV" '1,1'
names_db
req POST "?user=put_acl_none${U}&query=INSERT+INTO+${ABSENT}.put_acl_tw+FORMAT+CSV" '1,1'
names_db
