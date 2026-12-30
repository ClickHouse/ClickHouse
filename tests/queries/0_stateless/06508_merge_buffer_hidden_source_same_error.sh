#!/usr/bin/env bash
# Tags: no-replicated-database, shard
#       no-replicated-database: `DETACH DATABASE` / `ATTACH DATABASE` of an `Atomic` database with the `lazy_load_tables` setting.

# A user reads their own `Merge`, `Buffer` or `Distributed` table over a name on which they have no right.
# The answer is the same whether the source exists or not, and whatever its engine is.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_parallel_http_queries.lib
. "$CUR_DIR"/06505_parallel_http_queries.lib

own="${CLICKHOUSE_DATABASE}"
lazy="${CLICKHOUSE_DATABASE}_lazy"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u_none="u_none_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_full="u_full_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    drop_objects "
        DROP DATABASE IF EXISTS $lazy;
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none, $u_full;
    "
}
trap cleanup EXIT

columns="(x UInt8, arr Array(UInt8))"

buffers=""
buffer_tables=""
for source in "$hid src_mt" "$hid src_mem" "$hid src_log" "$hid src_absent" "$absent_db src_mt"
do
    read -r db table <<< "$source"
    name="${db#"$CLICKHOUSE_DATABASE"_}_${table#src_}"
    buffers="$buffers $name"
    engine="ENGINE = Buffer($db, $table, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000)"
    buffer_tables+="
        CREATE TABLE $own.buffer_$name $columns $engine;
        CREATE TABLE $lazy.buffer_$name $columns $engine;
        CREATE TABLE $own.nested_buffer_$name $columns ENGINE = Buffer($own, buffer_$name, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
        CREATE TABLE $own.alias_$name ENGINE = Alias($own, buffer_$name);
        CREATE TABLE $own.merge_buffer_$name $columns ENGINE = Merge('$own', '^buffer_$name\$');
        CREATE TABLE $own.dist_$name $columns ENGINE = Distributed(test_shard_localhost, $db, $table);
        CREATE TABLE $own.dist_type_$name (x String, arr Array(UInt8)) ENGINE = Distributed(test_shard_localhost, $db, $table);
        CREATE TABLE $own.dist_two_$name $columns ENGINE = Distributed(test_cluster_two_shards_localhost, $db, $table);
        CREATE MATERIALIZED VIEW $own.mv_$name TO $own.buffer_$name DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;"
done

${CLICKHOUSE_CLIENT} -mq "
    CREATE USER $u_none, $u_full IDENTIFIED WITH no_password;
    CREATE DATABASE $hid;
    CREATE DATABASE $lazy ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE $hid.src_mt $columns ENGINE = MergeTree ORDER BY x SAMPLE BY x;
    CREATE TABLE $hid.src_mem $columns ENGINE = Memory;
    CREATE TABLE $hid.src_log $columns ENGINE = StripeLog;
    INSERT INTO $hid.src_mt VALUES (1, [1]);
    INSERT INTO $hid.src_mem VALUES (1, [1]);
    INSERT INTO $hid.src_log VALUES (1, [1]);
    CREATE TABLE $own.plain $columns ENGINE = MergeTree ORDER BY x;
    INSERT INTO $own.plain VALUES (1, [1]);
    CREATE TABLE $own.merge_hid $columns ENGINE = Merge('$hid', '^src');
    CREATE TABLE $own.merge_nodb $columns ENGINE = Merge('$absent_db', '^src');

    $buffer_tables

    GRANT ALL ON $own.*, ALL ON $lazy.* TO $u_none, $u_full;
    GRANT ALL ON $hid.*, ALL ON $absent_db.* TO $u_full;
    DETACH DATABASE $lazy;
    ATTACH DATABASE $lazy;
"

# The error without the names of the tables, or the result.
function normalize()
{
    sed -E "s/ \(version .*//; s/DB::Exception: //; s/ Maybe you meant [^ ]+\?\.//; s/.*it's necessary to have the grant //; s/$hid|$absent_db/{db}/g; s/src_[a-z]+/{source}/g; s/(buffer|merge|alias|mv|dist)_[a-z_]+/{table}/g"
}

reader="$u_none"

# same TEMPLATE PREFIX NAME...: compares the answers of $reader for the tables PREFIX + NAME.
function same()
{
    local template=$1 prefix=$2
    shift 2
    start compare_tables "$reader" "$template" "${@/#/$prefix}"
}

function result()
{
    start query_result "$1" "$2" "SETTINGS prefer_localhost_replica = 1"
}

section "Buffer"
# shellcheck disable=SC2086
{
    for template in \
        "SELECT * FROM %T" \
        "SELECT count() FROM %T" \
        "SELECT * FROM %T PREWHERE x" \
        "SELECT * FROM %T SAMPLE 1 / 2" \
        "SELECT * FROM %T FINAL" \
        "SELECT arr.size0 FROM %T" \
        "SELECT * FROM loop(%T) LIMIT 1" \
        "EXPLAIN SELECT * FROM %T" \
        "EXPLAIN SELECT * FROM loop(%T)" \
        "CREATE VIEW v_%T AS SELECT * FROM loop(%T)" \
        "INSERT INTO %T SETTINGS async_insert = 0 VALUES (1, [1])" \
        "INSERT INTO %T SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (1, [1])"
    do
        same "$template" buffer_ $buffers
    done
    # The INSERTs leave no rows in the Buffer.
    finish
    same "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '%T'" buffer_ $buffers
    same "SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '%T'" buffer_ $buffers
    same "DESCRIBE TABLE %T" buffer_ $buffers

    section "Buffer behind an Alias, a materialized view and a table that is not loaded yet"
    same "SELECT * FROM %T PREWHERE x" alias_ $buffers
    same "SELECT * FROM %T PREWHERE x" mv_ $buffers
    same "SELECT * FROM ${CLICKHOUSE_DATABASE}_lazy.%T PREWHERE x" buffer_ $buffers

    section "Buffer behind a Merge"
    for source in "merge(currentDatabase(), '^%T\$')" "merge(REGEXP('^${CLICKHOUSE_DATABASE}\$'), '^%T\$')" "merge_%T"
    do
        for template in "SELECT * FROM $source" "SELECT * FROM $source PREWHERE x" "SELECT * FROM $source SAMPLE 1 / 2" "SELECT * FROM $source FINAL" "EXPLAIN SELECT * FROM $source"
        do
            same "$template" buffer_ $buffers
        done
    done

    section "Distributed with a shard on this server"
    for template in \
        "SELECT * FROM %T SETTINGS prefer_localhost_replica = 1" \
        "SELECT * FROM %T SETTINGS prefer_localhost_replica = 1, skip_unavailable_shards = 1" \
        "EXPLAIN SELECT * FROM %T SETTINGS prefer_localhost_replica = 1"
    do
        same "$template" dist_ $buffers
        same "$template" dist_two_ $buffers
    done
    same "SELECT x FROM %T ORDER BY x SETTINGS prefer_localhost_replica = 1" dist_type_ $buffers
    same "SELECT x FROM %T WHERE x IN (SELECT x FROM %T) SETTINGS prefer_localhost_replica = 1, distributed_product_mode = 'local'" dist_two_ $buffers
}

section "Merge"
for template in \
    "SELECT * FROM %T" \
    "SELECT count() FROM %T" \
    "SELECT * FROM %T PREWHERE x" \
    "SELECT * FROM %T SAMPLE 1 / 2" \
    "SELECT * FROM %T FINAL" \
    "SELECT arr.size0 FROM %T" \
    "SELECT * FROM loop(%T) LIMIT 1" \
    "EXPLAIN SELECT * FROM %T" \
    "EXPLAIN SELECT * FROM loop(%T)" \
    "CREATE VIEW v_%T AS SELECT * FROM loop(%T)" \
    "INSERT INTO %T VALUES (1, [1])" \
    "INSERT INTO %T SELECT x, arr FROM plain SETTINGS distributed_foreground_insert = 1" \
    "SELECT name, type, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = '%T'" \
    "SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '%T'" \
    "DESCRIBE TABLE %T"
do
    same "$template" merge_ hid nodb
done

section "A user who can read that table is denied on its source"
# shellcheck disable=SC2086
same "SELECT x FROM %T" nested_buffer_ $buffers

section "Tables that the user can read"
result "$u_none" "SELECT * FROM merge(currentDatabase(), '^plain\$') PREWHERE x"
result "$u_none" "SELECT * FROM loop(plain) LIMIT 2"

section "A user with a right on the sources"
for name in $buffers
do
    result "$u_full" "SELECT count() FROM buffer_$name"
    result "$u_full" "SELECT count() FROM merge_buffer_$name"
    result "$u_full" "SELECT count() FROM dist_$name"
    result "$u_full" "SELECT x FROM dist_type_$name ORDER BY x"
done
result "$u_full" "SELECT count() FROM nested_buffer_hid_mt"
result "$u_full" "SELECT * FROM loop(buffer_hid_mt) LIMIT 2"
result "$u_full" "SELECT count() FROM merge_hid"
result "$u_full" "SELECT count() FROM merge_nodb"

finish
