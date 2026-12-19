#!/usr/bin/env bash

# Access checks of an HTTP PUT upload that creates the table (http_put_create_table_with_inferred_schema_if_not_exists):
# readonly and allow_ddl from the user's settings, CREATE TABLE, INSERT and TABLE ENGINE grants, a table name with a dot,
# a constraint on create_table_empty_primary_key_by_default.
# A request prints the HTTP status and the X-ClickHouse-Exception-Code header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
DB2="${CLICKHOUSE_DATABASE_2}"
HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
CR="http_put_create_table_with_inferred_schema_if_not_exists=1"
# Not a literal in the URLs: --replace-log-memory-with-mergetree rewrites "engine=" followed by this name.
MEM=Memory
U="_${DB}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        DROP USER IF EXISTS put_acl_c_ro1${U}, put_acl_c_ro2${U}, put_acl_c_ro1c${U}, put_acl_c_noddl${U}, put_acl_c_c2${U},
            put_acl_c_c1${U}, put_acl_c_cc${U}, put_acl_c_dot${U}, put_acl_c_pk${U};
        DROP TABLE IF EXISTS put_acl_c_ro1, put_acl_c_ro2, put_acl_c_ro1c, put_acl_c_noddl, put_acl_c_x3, put_acl_c_v1, put_acl_c_x2,
            put_acl_c_x2c, \`put_acl_c_d.put_acl_c_e\`, put_acl_c_d, put_acl_c_e, put_acl_c_k4, put_acl_c_k1;
        DROP DATABASE IF EXISTS ${DB2};"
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
    CREATE DATABASE ${DB2};

    CREATE USER put_acl_c_ro1${U} IDENTIFIED WITH no_password SETTINGS readonly = 1, async_insert = 0;
    CREATE USER put_acl_c_ro2${U} IDENTIFIED WITH no_password SETTINGS readonly = 2, async_insert = 0;
    CREATE USER put_acl_c_ro1c${U} IDENTIFIED WITH no_password SETTINGS readonly = 1, async_insert = 0, ${CR};
    CREATE USER put_acl_c_noddl${U} IDENTIFIED WITH no_password SETTINGS allow_ddl = 0;
    CREATE USER put_acl_c_c2${U}, put_acl_c_c1${U}, put_acl_c_cc${U}, put_acl_c_dot${U} IDENTIFIED WITH no_password;
    CREATE USER put_acl_c_pk${U} IDENTIFIED WITH no_password SETTINGS create_table_empty_primary_key_by_default = 0 CONST;
    GRANT INSERT, CREATE TABLE ON ${DB}.* TO put_acl_c_ro1${U}, put_acl_c_ro2${U}, put_acl_c_ro1c${U}, put_acl_c_noddl${U},
        put_acl_c_c2${U}, put_acl_c_c1${U}, put_acl_c_pk${U};
    GRANT TABLE ENGINE ON * TO put_acl_c_ro1${U}, put_acl_c_ro2${U}, put_acl_c_ro1c${U}, put_acl_c_noddl${U}, put_acl_c_c2${U},
        put_acl_c_cc${U}, put_acl_c_dot${U}, put_acl_c_pk${U};
    GRANT TABLE ENGINE ON Log TO put_acl_c_c1${U};
    GRANT CREATE TABLE ON ${DB}.* TO put_acl_c_cc${U};
    GRANT INSERT(c1) ON ${DB}.put_acl_c_v1 TO put_acl_c_cc${U};
    GRANT CREATE TABLE, INSERT ON ${DB}.\`put_acl_c_d.put_acl_c_e\` TO put_acl_c_dot${U};"

echo "-- readonly = 1 and readonly = 2 in the user's settings refuse to create"
req PUT "${DB}/put_acl_c_ro1.CSV?user=put_acl_c_ro1${U}&${CR}" '1'
req PUT "${DB}/put_acl_c_ro2.CSV?user=put_acl_c_ro2${U}&${CR}" '1'
echo "-- also when the user's settings enable the creation"
req PUT "${DB}/put_acl_c_ro1c.CSV?user=put_acl_c_ro1c${U}" '1'
echo "-- allow_ddl = 0 refuses to create"
req PUT "${DB}/put_acl_c_noddl.CSV?user=put_acl_c_noddl${U}&${CR}&async_insert=0" '1'

echo "-- grants on another database do not apply"
req PUT "${DB2}/put_acl_c_x1.CSV?user=put_acl_c_c2${U}&${CR}&async_insert=0" '1,2'
echo "-- the creator gets no grants on the table it created"
req PUT "${DB}/put_acl_c_x3.CSV?user=put_acl_c_c2${U}&${CR}&async_insert=0" '1,2'
req POST "?user=put_acl_c_c2${U}" "SELECT count() FROM ${DB}.put_acl_c_x3"
req POST "?user=put_acl_c_c2${U}" "DROP TABLE ${DB}.put_acl_c_x3"
echo "-- INSERT on only some of the inferred columns: refused before the table is created"
req PUT "${DB}/put_acl_c_v1.CSV?user=put_acl_c_cc${U}&${CR}&async_insert=0" '1,2'
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE put_acl_c_v1"
req PUT "${DB}/put_acl_c_v1.CSV?user=put_acl_c_cc${U}&${CR}&async_insert=0" '1'
echo "-- a grant on another table engine is not enough"
req PUT "${DB}/put_acl_c_x2.CSV?user=put_acl_c_c1${U}&${CR}&default_table_engine=${MEM}&async_insert=0" '1,2'
req PUT "${DB}/put_acl_c_x2c.CSV?user=put_acl_c_c2${U}&${CR}&default_table_engine=${MEM}&async_insert=0" '1,2'
echo "-- grants on a table name with a dot do not apply to its parts"
req PUT "${DB}/put_acl_c_d.put_acl_c_e.CSV?user=put_acl_c_dot${U}&${CR}&async_insert=0" '1'
req PUT "${DB}/put_acl_c_d.CSV?user=put_acl_c_dot${U}&${CR}&async_insert=0" '1'
req PUT "${DB}/put_acl_c_e.CSV?user=put_acl_c_dot${U}&${CR}&async_insert=0" '1'
echo "-- the created table gets an empty primary key, although a constraint forbids it in CREATE TABLE"
req PUT "${DB}/put_acl_c_k4.CSV?user=put_acl_c_pk${U}&${CR}&async_insert=0" '1'
req POST "?user=put_acl_c_pk${U}" "CREATE TABLE ${DB}.put_acl_c_k1 (a Int32) ENGINE = MergeTree"

echo "-- created tables and their rows"
${CLICKHOUSE_CLIENT} -q "
    SELECT name, total_rows FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 'put_acl_c_') ORDER BY name;
    SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'put_acl_c_x2c';
    SELECT engine LIKE '%MergeTree', sorting_key = '' FROM system.tables WHERE database = currentDatabase() AND name = 'put_acl_c_k4';
    SELECT count() FROM system.tables WHERE database = '${DB2}';"
