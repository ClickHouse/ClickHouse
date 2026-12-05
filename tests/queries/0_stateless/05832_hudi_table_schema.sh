#!/usr/bin/env bash
# Tags: no-fasttest

# The structure of a Hudi table is inferred from its newest base file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="05832_hudi_table_schema/${CLICKHOUSE_TEST_UNIQUE_NAME}"

ID='{"name":"id","type":["null","long"],"default":null}'
NAME='{"name":"name","type":["null","string"],"default":null}'

function schema()
{
    local IFS=','
    echo "{\"type\":\"record\",\"name\":\"t\",\"fields\":[$*]}"
}

# Writes stdin to a file of the table.
function put()
{
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/$1', format='RawBLOB', structure='content String')
        SETTINGS s3_truncate_on_insert = 1
        FORMAT RawBLOB"
}

# Writes a completed commit with a schema.
function put_commit()
{
    ${CLICKHOUSE_CLIENT} --param_schema "$2" -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/$1', format='JSONEachRow')
        SETTINGS s3_truncate_on_insert = 1
        SELECT map('schema', {schema:String}) AS extraMetadata"
}

# Writes the rows of a query to a base file of the table.
function put_base_file()
{
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/$1')
        SETTINGS s3_truncate_on_insert = 1
        $2"
}

function describe()
{
    ${CLICKHOUSE_CLIENT} -q "
        DESCRIBE hudi(s3_conn, filename='${TABLE_PATH}/$1/')
        SETTINGS describe_compact_output = 1, print_pretty_type_names = 0"
}

# Reads a table that has a base file, then adds a newer base file that has one more column.
function add_column()
{
    local table=$1 older=$2 newer=$3
    printf 'hoodie.timeline.layout.version=1\n' | put "$table/.hoodie/hoodie.properties"
    put_commit "$table/.hoodie/20260101000000000.commit" "$(schema "$ID")"
    put_base_file "$table/${older}_0-0-0_20260101000000000.parquet" "SELECT toInt64(1) AS id"
    describe "$table"
    put_commit "$table/.hoodie/20260102000000000.commit" "$(schema "$ID" "$NAME")"
    put_base_file "$table/${newer}_0-0-0_20260102000000000.parquet" "SELECT toInt64(2) AS id, 'two' AS name"
    describe "$table"
    ${CLICKHOUSE_CLIENT} -q "SELECT id, name FROM hudi(s3_conn, filename='${TABLE_PATH}/$table/') ORDER BY id FORMAT CSV"
}

echo "A column that only the newest base file has is not omitted"
# The newest base file is the first one by name in a table and the last one in the other.
add_column newest_is_first b a
add_column newest_is_last a b
