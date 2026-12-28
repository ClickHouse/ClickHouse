#!/usr/bin/env bash
# Tags: no-replicated-database
#       no-replicated-database: `DETACH DATABASE` / `ATTACH DATABASE` of an `Atomic` database with the `lazy_load_tables` setting.

# A user reads their own `Merge` or `Buffer` table over a name on which they have no right.
# The answer is the same whether the source exists or not, and whatever its engine is.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

own="${CLICKHOUSE_DATABASE}"
lazy="${CLICKHOUSE_DATABASE}_lazy"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u_none="u_none_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_full="u_full_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    # A user cannot be dropped while it is the definer of a view.
    ${CLICKHOUSE_CLIENT} -mq "
        DROP VIEW IF EXISTS $own.mv_hid_mt;
        DROP VIEW IF EXISTS $own.mv_hid_mem;
        DROP VIEW IF EXISTS $own.mv_hid_log;
        DROP VIEW IF EXISTS $own.mv_hid_absent;
        DROP VIEW IF EXISTS $own.mv_nodb_mt;
        DROP DATABASE IF EXISTS $lazy;
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none, $u_full;
    "
}
cleanup
trap cleanup EXIT

columns="(x UInt8, arr Array(UInt8))"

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
"

buffers=""
for source in "$hid src_mt" "$hid src_mem" "$hid src_log" "$hid src_absent" "$absent_db src_mt"
do
    read -r db table <<< "$source"
    name="${db#"$CLICKHOUSE_DATABASE"_}_${table#src_}"
    buffers="$buffers $name"
    engine="ENGINE = Buffer($db, $table, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000)"
    ${CLICKHOUSE_CLIENT} -mq "
        CREATE TABLE $own.buffer_$name $columns $engine;
        CREATE TABLE $lazy.buffer_$name $columns $engine;
        CREATE TABLE $own.alias_$name ENGINE = Alias($own, buffer_$name);
        CREATE MATERIALIZED VIEW $own.mv_$name TO $own.buffer_$name DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    " 2>&1
done

${CLICKHOUSE_CLIENT} -mq "
    CREATE VIEW $own.definer_view DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM $own.buffer_hid_mt;
    GRANT ALL ON $own.* TO $u_none, $u_full;
    GRANT ALL ON $lazy.* TO $u_none, $u_full;
    GRANT ALL ON $hid.* TO $u_full;
    GRANT ALL ON $absent_db.* TO $u_full;
    DETACH DATABASE $lazy;
    ATTACH DATABASE $lazy;
"

# The error without the names of the tables, or the result.
function run()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$1" -d "$2" \
        | sed -E "s/ \(version .*//; s/DB::Exception: //; s/ Maybe you meant [^ ]+\?\.//; s/.*it's necessary to have the grant //; s/$hid|$absent_db/{db}/g; s/src_[a-z]+/{source}/g; s/(buffer|merge|alias|mv)_[a-z_]+/{table}/g" \
        | tr '\n' ' '
}

# same TEMPLATE PREFIX NAME...: one answer for all the tables, or the different ones.
function same()
{
    local template=$1 prefix=$2 name
    shift 2
    echo "$template"
    for name in "$@"
    do
        run "$u_none" "${template//%T/$prefix$name}"
        echo
    done | uniq -c | sed -E 's/^ *[0-9]+/   /; s/ +$//'
}

echo "-- Buffer"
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
        "INSERT INTO %T VALUES (1, [1])"
    do
        same "$template" buffer_ $buffers
    done
    same "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '%T'" buffer_ $buffers
    same "SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '%T'" buffer_ $buffers
    same "DESCRIBE TABLE %T" buffer_ $buffers

    echo "-- Buffer behind an Alias, a materialized view and a table that is not loaded yet"
    same "SELECT * FROM %T PREWHERE x" alias_ $buffers
    same "SELECT * FROM %T PREWHERE x" mv_ $buffers
    same "SELECT * FROM ${CLICKHOUSE_DATABASE}_lazy.%T PREWHERE x" buffer_ $buffers
}

echo "-- Merge"
for template in \
    "SELECT * FROM %T" \
    "SELECT count() FROM %T" \
    "SELECT * FROM %T PREWHERE x" \
    "SELECT * FROM %T SAMPLE 1 / 2" \
    "SELECT * FROM %T FINAL" \
    "SELECT arr.size0 FROM %T" \
    "SELECT * FROM loop(%T) LIMIT 1" \
    "EXPLAIN SELECT * FROM %T" \
    "INSERT INTO %T VALUES (1, [1])" \
    "INSERT INTO %T SELECT x, arr FROM plain SETTINGS distributed_foreground_insert = 1" \
    "SELECT name, type, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = '%T'" \
    "SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '%T'" \
    "DESCRIBE TABLE %T"
do
    same "$template" merge_ hid nodb
done

echo "-- A view that runs as a user with a right on the source"
run "$u_none" "SELECT * FROM definer_view"
echo

echo "-- A user with a right on the sources"
for name in $buffers
do
    echo "buffer_$name: $(run "$u_full" "SELECT count() FROM buffer_$name")"
done
echo "merge_hid: $(run "$u_full" "SELECT count() FROM merge_hid")"
echo "merge_nodb: $(run "$u_full" "SELECT count() FROM merge_nodb")"
