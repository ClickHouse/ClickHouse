#!/usr/bin/env bash

# The `http_put_create_table_with_inferred_schema_if_not_exists` setting: an HTTP PUT upload to a table path
# creates the destination table if it does not exist, with the structure inferred from the uploaded data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
CREATE="http_put_create_table_with_inferred_schema_if_not_exists=1"

INSERT_ONLY_USER="put_create_insert_only_${DB}"
CREATE_ONLY_USER="put_create_create_only_${DB}"
BOTH_USER="put_create_both_${DB}"
QUOTA_USER="put_create_quota_${DB}"
QUOTA="put_create_quota_${DB}"
WRITTEN_QUOTA_USER="put_create_quota_written_${DB}"
WRITTEN_QUOTA="put_create_quota_written_${DB}"
HEADERS="${CLICKHOUSE_TMP}/headers_${DB}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS \`${QUOTA}\`, \`${WRITTEN_QUOTA}\`"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS \`${INSERT_ONLY_USER}\`, \`${CREATE_ONLY_USER}\`, \`${BOTH_USER}\`, \`${QUOTA_USER}\`, \`${WRITTEN_QUOTA_USER}\`"
    rm -f "${HEADERS}"
}
trap cleanup EXIT

# Uploads the standard input to the path $1 of the test database. The rest of the arguments are passed to curl.
# Prints OK for a successful upload (it returns nothing), or the name of the error.
function put()
{
    local path=$1
    shift
    local response
    response=$(curl -sS -X PUT --data-binary @- "$@" "${BASE_URL}/${DB}/${path}" 2>&1)
    if [ -z "${response}" ]
    then
        echo "OK"
    else
        echo "${response}" | grep -oE '\([A-Z_]+\)' | tail -n1
    fi
}

# Uploads the standard input to the path $1 of the test database, prints the HTTP status and X-ClickHouse-Exception-Code.
function put_status()
{
    local code exception_code
    code=$(${CLICKHOUSE_CURL} -sS -o /dev/null -D "${HEADERS}" -w '%{http_code}' -X PUT --data-binary @- "${BASE_URL}/${DB}/$1")
    exception_code=$(grep -i '^X-ClickHouse-Exception-Code:' "${HEADERS}" | sed 's/\r$//' | awk '{print $2}')
    echo "${code}${exception_code:+ $exception_code}"
}

function show_table()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '$1' ORDER BY position;
        SELECT * FROM \`$1\` ORDER BY ALL;"
}

function table_exists()
{
    ${CLICKHOUSE_CLIENT} -q "EXISTS TABLE \`$1\`"
}

echo "-- disabled by default: the table must exist"
printf '1,"one",1.5\n' | put "t_disabled.CSV"
table_exists t_disabled

echo "-- CSV: the names and the types of the columns are inferred"
printf '1,"one",1.5\n2,"two",2.5\n' | put "t_csv.CSV?${CREATE}"
show_table t_csv

echo "-- the default engine with an empty primary key"
${CLICKHOUSE_CLIENT} -q "
    SELECT engine LIKE '%MergeTree', sorting_key = '', primary_key = ''
    FROM system.tables WHERE database = currentDatabase() AND name = 't_csv'"

echo "-- the next upload goes into the existing table"
printf '3,"three",3.5\n' | put "t_csv.CSV?${CREATE}"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_csv"

echo "-- JSONEachRow"
printf '{"id":1,"tags":["a","b"]}\n{"id":2,"tags":[]}\n' | put "t_json.JSONEachRow?${CREATE}"
show_table t_json

echo "-- Native: the structure is in the data"
${CLICKHOUSE_CLIENT} -q "SELECT toUInt32(number) AS n, toString(number) AS s FROM numbers(3) FORMAT Native" \
    | put "t_native.Native?${CREATE}"
show_table t_native

echo "-- a compressed body"
printf 'id,name\n1,"one"\n2,"two"\n' | gzip -c | put "t_gz.CSVWithNames.gz?${CREATE}"
show_table t_gz

echo "-- the input_format setting overrides the format from the path"
printf '{"k":1,"v":"x"}\n' | put "t_override.CSV?${CREATE}&input_format=JSONEachRow"
show_table t_override

echo "-- the default_table_engine setting"
printf '1\n' | put "t_memory.CSV?${CREATE}&default_table_engine=Memory"
${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_memory'"

echo "-- the data read for the schema inference is inserted as well as the rest of a large chunked body"
${CLICKHOUSE_CLIENT} -q "SELECT number, toString(number) FROM numbers(100000) FORMAT CSV" \
    | put "t_large.CSV?${CREATE}" --http1.1 -H 'Transfer-Encoding: chunked'
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(c1), uniqExact(c2) FROM t_large"

echo "-- a deferred 100 Continue response"
printf '1,"deferred"\n' \
    | put "t_deferred.CSV?${CREATE}" --http1.1 -H 'Expect: 100-continue' -H 'X-ClickHouse-100-Continue: defer' \
        --expect100-timeout 300 --max-time 60
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t_deferred"

echo "-- a format without schema inference"
printf 'abc' | put "t_row_binary.RowBinary?${CREATE}"
table_exists t_row_binary

echo "-- data that does not parse"
printf 'this is not JSON\n' | put "t_garbage.JSONEachRow?${CREATE}"
table_exists t_garbage

echo "-- readonly"
printf '1\n' | put "t_readonly.CSV?${CREATE}&readonly=1"
table_exists t_readonly

cleanup
${CLICKHOUSE_CLIENT} -q "CREATE USER \`${INSERT_ONLY_USER}\`, \`${CREATE_ONLY_USER}\`, \`${BOTH_USER}\`, \`${QUOTA_USER}\`, \`${WRITTEN_QUOTA_USER}\` IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${DB}.* TO \`${INSERT_ONLY_USER}\`, \`${BOTH_USER}\`, \`${QUOTA_USER}\`, \`${WRITTEN_QUOTA_USER}\`"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TABLE ON ${DB}.* TO \`${CREATE_ONLY_USER}\`, \`${BOTH_USER}\`, \`${QUOTA_USER}\`, \`${WRITTEN_QUOTA_USER}\`"
# The server can be configured to require a grant for the table engine as well (`table_engines_require_grant`).
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON * TO \`${CREATE_ONLY_USER}\`, \`${BOTH_USER}\`, \`${QUOTA_USER}\`, \`${WRITTEN_QUOTA_USER}\`"
# The intervals of a quota are aligned to the clock. An interval of an hour ends at every round hour, and a test that
# runs across that moment has the second upload in a new interval, where it is allowed. This one ends in 2070.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA \`${QUOTA}\` FOR INTERVAL 100 year MAX queries = 1 TO \`${QUOTA_USER}\`"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA \`${WRITTEN_QUOTA}\` FOR INTERVAL 100 year MAX written_bytes = 10 TO \`${WRITTEN_QUOTA_USER}\`"

echo "-- the CREATE TABLE privilege is required"
printf '1\n' | put "t_insert_only.CSV?${CREATE}&user=${INSERT_ONLY_USER}"
table_exists t_insert_only

echo "-- the INSERT privilege is required, and no empty table is left without it"
printf '1\n' | put "t_create_only.CSV?${CREATE}&user=${CREATE_ONLY_USER}"
table_exists t_create_only

echo "-- both privileges"
printf '1\n' | put "t_both.CSV?${CREATE}&user=${BOTH_USER}"
table_exists t_both

echo "-- the INSERT privilege is enough for a table that exists"
printf '2\n' | put "t_both.CSV?${CREATE}&user=${INSERT_ONLY_USER}"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_both"

echo "-- an upload over the quota does not create a table"
printf '1\n' | put "t_quota_first.CSV?${CREATE}&user=${QUOTA_USER}"
printf '1\n' | put "t_quota_second.CSV?${CREATE}&user=${QUOTA_USER}"
table_exists t_quota_first
table_exists t_quota_second

echo "-- an asynchronous upload over the quota does not create a table"
printf '1\n' | put_status "t_quota_async.CSV?${CREATE}&user=${QUOTA_USER}&async_insert=1&wait_for_async_insert=1"
table_exists t_quota_async

echo "-- an upload over the written quota does not create a table, also with async_insert"
# 3 Nullable(Int64) rows are 27 bytes: this upload to an existing table uses up the quota.
printf '1\n2\n3\n' | put "t_both.CSV?user=${WRITTEN_QUOTA_USER}&async_insert=0" > /dev/null
printf '1\n' | put_status "t_written_sync.CSV?${CREATE}&user=${WRITTEN_QUOTA_USER}&async_insert=0"
printf '1\n' | put_status "t_written_async.CSV?${CREATE}&user=${WRITTEN_QUOTA_USER}&async_insert=1&wait_for_async_insert=1"
table_exists t_written_sync
table_exists t_written_async
