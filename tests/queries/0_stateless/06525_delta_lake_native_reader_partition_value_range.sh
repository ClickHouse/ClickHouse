#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake tables (`enable_delta_lake_native_metadata_reader`)
# decodes `partitionValues` of a data file as the partition value serialization of the Delta Lake protocol
# (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization): `byte` is an
# Int8, `short` an Int16, `float` a 32-bit float, `date` a date and `timestamp` a timestamp in microseconds.
# A value at either end of the range of the type is decoded. A value that is not a serialization of its
# type, or outside the range of its type, is INCORRECT_DATA and not a value that is truncated silently.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_partition_value_range"
rm -rf "$BASE"

# The only non-partition column of every table. `schemaString` is JSON inside a JSON string.
X_FIELD='{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}'

# field <name> <Delta Lake type>: one more field of `schemaString`
function field()
{
    printf ',{\\"name\\":\\"%s\\",\\"type\\":\\"%s\\",\\"nullable\\":true,\\"metadata\\":{}}' "$1" "$2"
}

# add <data file> <size> <partition values>: an `add` action
function add()
{
    echo "{\"add\":{\"path\":\"$1\",\"partitionValues\":$3,\"size\":$2,\"modificationTime\":0,\"dataChange\":true}}"
}

# write_table <table> <fields of schemaString after x> <partition columns> <add actions>...
function write_table()
{
    mkdir -p "$BASE/$1/_delta_log"
    {
        echo '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
        echo "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[$X_FIELD$2]}\",\"partitionColumns\":[$3],\"configuration\":{}}}"
        printf '%s\n' "${@:4}"
    } > "$BASE/$1/_delta_log/00000000000000000000.json"
}

# reject <number> <Delta Lake type> <partition value>: a table with one partition column `p` of this type
# and one data file with this value of it. A partition value is decoded while the transaction log is read,
# before any data file is opened, so a table whose value is rejected needs no data file.
function reject()
{
    write_table "reject_$1" "$(field p "$2")" '"p"' "$(add 1.parquet 0 "{\"p\":\"$3\"}")"
    echo -n "$2 '$3': "
    $CLICKHOUSE_LOCAL --enable_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$BASE/reject_$1')" 2>&1 \
        | grep -o -m1 INCORRECT_DATA || echo 'accepted'
}

# Both ends of the range of `byte` and of `short`, and a `float`. The data files hold only the column `x`.
mkdir -p "$BASE/in_range"
$CLICKHOUSE_LOCAL --query "INSERT INTO FUNCTION file('$BASE/in_range/1.parquet') SELECT 1::Int32 AS x"
cp "$BASE/in_range/1.parquet" "$BASE/in_range/2.parquet"
SIZE=$(wc -c < "$BASE/in_range/1.parquet")
write_table in_range "$(field b byte)$(field s short)$(field f float)" '"b","s","f"' \
    "$(add 1.parquet "$SIZE" '{"b":"127","s":"32767","f":"0.5"}')" \
    "$(add 2.parquet "$SIZE" '{"b":"-128","s":"-32768","f":"-0.5"}')"
$CLICKHOUSE_LOCAL --enable_delta_lake_native_metadata_reader 1 --query "
    SELECT b, s, f, toTypeName(b), toTypeName(s), toTypeName(f)
    FROM deltaLakeLocal('$BASE/in_range') ORDER BY b"

reject 1 byte x
reject 2 byte 128
reject 3 byte -129
reject 4 date 2026-13-99
reject 5 timestamp yesterday

rm -rf "$BASE"
