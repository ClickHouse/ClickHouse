#!/usr/bin/env bash

# A table or a database in the path of an HTTP request: a user without any right on the name gets the same answer whether it exists or not.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u_none="u_none_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"
url="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none, $u_show;
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_table (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE USER $u_none, $u_show IDENTIFIED WITH no_password;
    GRANT SHOW TABLES ON $hid.* TO $u_show;
    GRANT SHOW TABLES ON $absent_db.* TO $u_show;
    GRANT CREATE TEMPORARY TABLE, TABLE ENGINE ON *.* TO $u_none;
"

# Prints the HTTP code and the message, without the names.
function request()
{
    local user=$1 name=$2
    shift 2
    ${CLICKHOUSE_CURL} -sS "$@" -w '\n%{http_code}\n' | tr '\n' ' ' \
        | sed -E "s/ \(version [^)]*\)+//; s/DB::Exception: //; s/$user/{user}/g; s/${name%.*}/{db}/g; s/${name#*.}/{table}/g"
    echo
}

function get()
{
    for name in "$hid.hid_table" "$hid.absent_table" "$absent_db.hid_table"
    do
        request "$1" "$name" "$url/${name/.//}$2?user=$1"
    done | uniq -c | sed 's/^ *//'
}

function put()
{
    for name in "$hid.hid_table" "$hid.absent_table" "$absent_db.hid_table"
    do
        request "$1" "$name" -X PUT --data-binary 1 "$url/${name/.//}.CSV?user=$1&http_put_create_table_with_inferred_schema_if_not_exists=$2"
    done | uniq -c | sed 's/^ *//'
}

echo "-- GET"
get "$u_none" ""
get "$u_none" ".CSV"
echo "-- PUT"
put "$u_none" 0
put "$u_none" 1

echo "-- A user who can see the names"
get "$u_show" ".CSV"
put "$u_show" 0

echo "-- A request with its own query does not read the table of the path"
for name in "$hid.hid_table" "$hid.absent_table"
do
    request "$u_none" "$name" "$url/${name/.//}.CSV?user=$u_none&query=SELECT+dummy+FROM+system.one"
done

echo "-- A temporary table is read instead of a table of the current database"
for table in hid_table absent_table
do
    session="user=$u_none&database=$hid&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_$table"
    request "$u_none" "$hid.$table" "$url/$table?$session"
    ${CLICKHOUSE_CURL} -sS "$url/?$session" -d "CREATE TEMPORARY TABLE $table AS SELECT 7"
    request "$u_none" "$hid.$table" "$url/$table?$session"
    request "$u_none" "$hid.$table" "$url/$hid/$table?$session"
done

${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '$hid'"
