#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the build of the fast test has no Parquet, Arrow and ORC.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The result of a query encoded by the server in a binary format (`--server-side-formatting`) is read back by
# `clickhouse-local`, and must be the same as the result encoded by the client.
query="SELECT number AS id, toString(number) AS s, [number, 1] AS arr, toDecimal64(number, 3) AS d, if(number % 2, NULL, number) AS n
       FROM numbers(100000)"
structure='id UInt64, s String, arr Array(UInt64), d Decimal64(3), n Nullable(UInt64)'

for format in Parquet Arrow ArrowStream ORC Avro
do
    native_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.native.$format"
    server_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.server.$format"
    $CLICKHOUSE_CLIENT --query "$query FORMAT $format" > "$native_file"
    $CLICKHOUSE_CLIENT --server-side-formatting --query "$query FORMAT $format" > "$server_file"
    native=$($CLICKHOUSE_LOCAL --query "SELECT * FROM file('$native_file', '$format', '$structure') ORDER BY id FORMAT TSV" | md5sum)
    server=$($CLICKHOUSE_LOCAL --query "SELECT * FROM file('$server_file', '$format', '$structure') ORDER BY id FORMAT TSV" | md5sum)
    rows=$($CLICKHOUSE_LOCAL --query "SELECT count() FROM file('$server_file', '$format', '$structure')")
    if [ "$native" == "$server" ] && [ "$rows" == "100000" ]; then
        echo "$format: OK"
    else
        echo "$format: DIFF ($rows rows)"
    fi
    rm -f "$native_file" "$server_file"
done
