#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Before 26.6, an `S3` table with `PARTITION BY`, no `partition_strategy` and a path with neither a glob
# nor `{_partition_id}` had no partition strategy, and its definition was stored without `partition_strategy`.
# Since 26.6, `CREATE` with the implicit `hive` strategy stores the same text. So a stored definition loads
# with no strategy when `hive` can't take its partition key, and with `hive` otherwise. The load keeps the
# stored definition as it is.

url="http://localhost:11111/test/${CLICKHOUSE_DATABASE}"

# A full `ATTACH` replays a stored definition, as `RESTORE` does. The tables live in a clickhouse-local data
# directory that all the steps below share.
local_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_tables"
rm -rf "$local_dir"
$CLICKHOUSE_LOCAL --path "$local_dir" -q "CREATE DATABASE db ENGINE = Atomic"
LOCAL="$CLICKHOUSE_LOCAL --path $local_dir --database db"

function attach_stored_definition()
{
    local name=$1 columns=$2 key=$3
    local path=${4:-$name.parquet} engine_extra=${5:-}
    local uuid
    uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
    $LOCAL --send_logs_level=error -q "ATTACH TABLE $name UUID '$uuid' ($columns)
        ENGINE = S3('$url/$path', 'NOSIGN', 'Parquet'$engine_extra) PARTITION BY $key"
}

query_describe="SELECT name, partition_key, extract(create_table_query, 'partition_strategy = \'(\\\\w+)\'') FROM system.tables"

function describe()
{
    $LOCAL -q "$query_describe WHERE database = currentDatabase() AND name = '$1'"
}

echo "-- keys 'hive' can't take: no strategy"
attach_stored_definition t_nullable 'k Nullable(String), x UInt64' 'k'
attach_stored_definition t_low_cardinality 'k LowCardinality(String), x UInt64' 'k'
attach_stored_definition t_expression 'd Date, x UInt64' 'toYYYYMM(d)'
attach_stored_definition t_unknown_column 'x UInt64' 'nonexistent'
attach_stored_definition t_tuple_with_float 'k String, f Float64' '(k, f)'
attach_stored_definition t_every_column 'k String, x UInt64' '(k, x)'
attach_stored_definition t_schema_hash 'k String, x UInt64' 'k' '{_schema_hash}/data.parquet'
for name in t_nullable t_low_cardinality t_expression t_unknown_column t_tuple_with_float t_every_column t_schema_hash; do describe $name; done

echo "-- keys 'hive' can take: 'hive', definition unchanged"
attach_stored_definition t_string 'k String, x UInt64' 'k'
attach_stored_definition t_tuple 'a UInt32, b Date, x UInt64' '(a, b)'
attach_stored_definition t_expression_naming_column 'k UInt64, `toString(k)` String, x UInt64' 'toString(k)'
for name in t_string t_tuple t_expression_naming_column; do describe $name; done

echo "-- short ATTACH"
for name in t_nullable t_string; do
    # In one run: the next clickhouse-local start loads a table detached without `PERMANENTLY` again.
    $LOCAL -q "DETACH TABLE $name; ATTACH TABLE $name"
    describe $name
done

echo "-- RESTORE"
backup_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_backup"
rm -rf "$backup_dir"
backup="File('$backup_dir')"
$LOCAL -q "BACKUP TABLE t_nullable TO $backup FORMAT Null" -- --backups.allowed_path="$backup_dir"
$LOCAL -q "RESTORE TABLE t_nullable AS t_restored FROM $backup FORMAT Null" -- --backups.allowed_path="$backup_dir"
describe t_restored

echo "-- the format doesn't decide: with format 'auto' and a key 'hive' can take, 'hive' refuses the format, as before"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
$LOCAL -q "ATTACH TABLE t_auto_format UUID '$uuid' (k String, x UInt64)
    ENGINE = S3('$url/t_auto_format', 'NOSIGN', 'auto') PARTITION BY k" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo "-- a full ATTACH without columns: 'hive' refuses the key, as before"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
$LOCAL -q "ATTACH TABLE t_no_columns UUID '$uuid'
    ENGINE = S3('$url/t_no_columns.parquet', 'NOSIGN', 'Parquet') PARTITION BY k" 2>&1 | grep -o -m1 'UNKNOWN_IDENTIFIER'

echo "-- an explicit 'hive' is still checked"
attach_stored_definition t_explicit_hive 'k Nullable(String), x UInt64' 'k' 't_explicit_hive.parquet' ", partition_strategy = 'hive'" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo "-- CREATE is unchanged"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_create_string (k String, x UInt64) ENGINE = S3('$url/t_create_string', 'NOSIGN', 'Parquet') PARTITION BY k"
$CLICKHOUSE_CLIENT -q "$query_describe WHERE database = currentDatabase() AND name = 't_create_string'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_create_nullable (k Nullable(String), x UInt64) ENGINE = S3('$url/t_create_nullable', 'NOSIGN', 'Parquet') PARTITION BY k" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo "-- a table with no strategy reads and writes the file at the path"
$LOCAL -q "INSERT INTO t_nullable VALUES ('a', 1), (NULL, 2), ('c', 3)"
$LOCAL -q "SELECT count() FROM t_nullable"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM s3('$url/t_nullable.parquet', 'NOSIGN', 'Parquet')"

echo "-- startup with stored definitions that have no 'partition_strategy'"
dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
# `wildcard` stores `partition_strategy = 'none'`; removing it gives the definitions that 26.5 stored.
$CLICKHOUSE_LOCAL --path "$dir" -q "
    CREATE DATABASE d ENGINE = Atomic;
    SET file_like_engine_default_partition_strategy = 'wildcard';
    CREATE TABLE d.t_nullable (k Nullable(String), x UInt64) ENGINE = S3('$url/local_nullable.parquet', 'NOSIGN', 'Parquet') PARTITION BY k;
    CREATE TABLE d.t_string (k String, x UInt64) ENGINE = S3('$url/local_string.parquet', 'NOSIGN', 'Parquet') PARTITION BY k;
    CREATE TABLE d.t_alias (k UInt64, p String, x UInt64) ENGINE = S3('$url/local_alias', 'NOSIGN', 'Parquet') PARTITION BY k;
    CREATE TABLE d.t_alias_column (k String, p Nullable(String), x UInt64) ENGINE = S3('$url/local_alias_column', 'NOSIGN', 'Parquet') PARTITION BY k;
    CREATE TABLE d.t_alias_reference (k Nullable(String), x UInt64, v UInt64) ENGINE = S3('$url/local_alias_reference', 'NOSIGN', 'Parquet') PARTITION BY k;"
sed -i --follow-symlinks "s/, partition_strategy = 'none'//" "$dir"/metadata/d/*.sql
# `CREATE` refuses an alias in `PARTITION BY` since 26.11, but definitions stored before load as they are. An alias
# changes what the names of the key refer to, so a key with an alias loads with 'hive', as it did before.
sed -i --follow-symlinks 's/^PARTITION BY k$/PARTITION BY tuple(toString(k) AS p)/' "$dir"/metadata/d/t_alias.sql
sed -i --follow-symlinks 's/^PARTITION BY k$/PARTITION BY tuple(k AS p)/' "$dir"/metadata/d/t_alias_column.sql
sed -i --follow-symlinks 's/^PARTITION BY k$/PARTITION BY tuple(toString(x) AS k, k AS v)/' "$dir"/metadata/d/t_alias_reference.sql
$CLICKHOUSE_LOCAL --path "$dir" -q "$query_describe WHERE database = 'd' ORDER BY name"
rm -rf "$dir"

rm -rf "$local_dir" "$backup_dir"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_create_string"
