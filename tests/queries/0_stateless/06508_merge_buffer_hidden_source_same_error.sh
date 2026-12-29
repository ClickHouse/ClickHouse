#!/usr/bin/env bash
# Tags: no-replicated-database, shard
#       no-replicated-database: `DETACH DATABASE` / `ATTACH DATABASE` of an `Atomic` database with the `lazy_load_tables` setting.

# A user reads their own `Merge`, `Buffer` or `Distributed` table over a name on which they have no right.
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
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_view="u_view_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_plain="u_plain_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_see="u_see_${CLICKHOUSE_TEST_UNIQUE_NAME}"

output_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.output"

function cleanup()
{
    rm -f "$output_file".*
    # The views before the users: a user cannot be dropped while it is the definer of a view.
    {
        ${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "SELECT 'DROP TABLE ' || name || ';' FROM system.tables WHERE database = currentDatabase() AND engine = 'MaterializedView'"
        echo "
            DROP DATABASE IF EXISTS $lazy;
            DROP DATABASE IF EXISTS $hid;
            DROP USER IF EXISTS $u_none, ${u_none}_renamed, $u_full, $u_show, $u_view, $u_plain, $u_see;
        "
    } | ${CLICKHOUSE_CLIENT}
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

# The read of these tables is denied before their source is looked up.
denied_early="hid_mt hid_mem hid_absent"
for name in $denied_early
do
    buffer_tables+="
        GRANT SHOW TABLES ON $own.buffer_$name, SELECT ON $own.merge_buffer_$name, SELECT ON $own.nested_buffer_$name, SELECT ON $own.alias_$name TO $u_show;
        CREATE MATERIALIZED VIEW $own.mv_restricted_$name TO $own.buffer_$name DEFINER = $u_see SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
        GRANT SELECT ON $own.mv_restricted_$name TO $u_see;
        GRANT SELECT(_table) ON $own.buffer_$name TO $u_plain;"
    for child in buffer nested_buffer alias merge_buffer mv
    do
        buffer_tables+="
            CREATE TABLE $own.merge_plain_${child}_$name $columns ENGINE = Merge('$own', '^(plain|${child}_$name)\$');
            GRANT SHOW TABLES ON $own.${child}_$name, SELECT ON $own.merge_plain_${child}_$name TO $u_see;
            GRANT SELECT ON $own.merge_plain_${child}_$name TO $u_plain;"
    done
done

${CLICKHOUSE_CLIENT} -mq "
    CREATE USER $u_none, $u_full, $u_show, $u_view, $u_plain, $u_see IDENTIFIED WITH no_password;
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

    CREATE VIEW $own.definer_view DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM $own.buffer_hid_mt;
    CREATE VIEW $own.definer_view_merge DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM $own.merge_buffer_hid_mt;
    CREATE VIEW $own.definer_view_dist DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM $own.dist_hid_mt;
    CREATE MATERIALIZED VIEW $own.mv_definer_dist TO $own.dist_hid_mt DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    CREATE MATERIALIZED VIEW $own.mv_nobody_dist TO $own.dist_hid_mt SQL SECURITY NONE AS SELECT x, arr FROM $own.plain;
    CREATE MATERIALIZED VIEW $own.mv_definer_merge TO $own.merge_hid DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    CREATE MATERIALIZED VIEW $own.mv_renamed_dist TO $own.dist_hid_mt DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    CREATE MATERIALIZED VIEW $own.mv_renamed_type TO $own.dist_type_hid_mt DEFINER = $u_none SQL SECURITY NONE AS SELECT toString(x) AS x, arr FROM $own.plain;
    CREATE TABLE $own.merge_plain_mv_renamed_dist $columns ENGINE = Merge('$own', '^(plain|mv_renamed_dist)\$');
    CREATE MATERIALIZED VIEW $own.mv_definer_type TO $own.dist_type_hid_mt DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT toString(x) AS x, arr FROM $own.plain;
    GRANT SELECT ON $own.mv_definer_dist, SELECT ON $own.mv_nobody_dist, SELECT ON $own.mv_definer_merge TO $u_view;
    GRANT SELECT ON $own.mv_definer_type, SELECT ON $own.mv_renamed_type TO $u_view;
    GRANT SELECT ON $own.plain TO $u_plain, $u_see;
    GRANT SELECT ON $own.merge_plain_mv_renamed_dist TO $u_plain;
    GRANT ALL ON $own.*, ALL ON $lazy.* TO $u_none, $u_full;
    GRANT ALL ON $hid.*, ALL ON $absent_db.* TO $u_full;
    DETACH DATABASE $lazy;
    ATTACH DATABASE $lazy;
"

# The error without the names of the tables, or the result.
function run()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$1" -d "$2" \
        | sed -E "s/ \(version .*//; s/DB::Exception: //; s/ Maybe you meant [^ ]+\?\.//; s/.*it's necessary to have the grant //; s/$hid|$absent_db/{db}/g; s/src_[a-z]+/{source}/g; s/(buffer|merge|alias|mv|dist)_[a-z_]+/{table}/g" \
        | tr '\n' ' '
}

reader="$u_none"

# start FUNCTION...: runs the function in the background, eight at a time. `finish` prints the outputs in the order of the calls.
# In a build with a sanitizer the first error of each kind takes more than a second, because its stack trace is not in the cache.
started=0
function start()
{
    "$@" > "$output_file.$started" &
    started=$((started + 1))
    ((started % 8 != 0)) || wait
}

function finish()
{
    local i
    wait
    for ((i = 0; i < started; i++))
    do
        cat "$output_file.$i"
    done
    started=0
}

function section()
{
    finish
    echo "-- $1"
}

# compare TEMPLATE PREFIX NAME...: one answer of $reader for all the tables, or the different ones.
function compare()
{
    local template=$1 prefix=$2 name
    shift 2
    echo "$template"
    for name in "$@"
    do
        run "$reader" "${template//%T/$prefix$name}"
        echo
    done | uniq -c | sed -E 's/^ *[0-9]+/   /; s/ +$//'
}

function same()
{
    start compare "$@"
}

# query_result USER QUERY: the query and its rows, or the code of the error.
function query_result()
{
    local answer
    answer=$(run "$1" "$2 SETTINGS prefer_localhost_replica = 1")
    echo "$2: $(grep -o -E '\([A-Z_]+\) $' <<< "$answer" || echo "$answer")" | sed -E 's/ +$//'
}

function result()
{
    start query_result "$@"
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
        "INSERT INTO %T VALUES (1, [1])"
    do
        same "$template" buffer_ $buffers
    done
    # The INSERT leaves no rows in the Buffer.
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

section "A view that runs as a user with a right on the source"
for view in definer_view definer_view_merge definer_view_dist
do
    result "$u_none" "SELECT * FROM $view"
done

section "A materialized view that is read as a user with a right on the source"
for view in mv_definer_dist mv_nobody_dist mv_definer_merge
do
    result "$u_view" "SELECT x FROM $view"
    result "$u_view" "SELECT x FROM $view ORDER BY x"
    result "$u_view" "SELECT x FROM $view GROUP BY x ORDER BY x"
    result "$u_view" "SELECT DISTINCT x FROM $view ORDER BY x"
done
result "$u_view" "SELECT x FROM mv_definer_type ORDER BY x"

section "A Merge skips the tables that the user cannot see"
for table in dist_hid_mt dist_hid_absent merge_hid merge_nodb mv_definer_dist
do
    result "$u_plain" "SELECT x FROM merge(currentDatabase(), '^(plain|$table)\$')"
    result "$u_plain" "SELECT x FROM merge(currentDatabase(), '^(plain|$table)\$') ORDER BY x"
done

section "The read is denied on the matched table itself"
# shellcheck disable=SC2086
{
    reader="$u_show"
    same "SELECT x FROM %T" merge_buffer_ $denied_early
    same "SELECT x FROM %T PREWHERE x" merge_buffer_ $denied_early

    reader="$u_see"
    for child in buffer nested_buffer alias merge_buffer
    do
        for template in \
            "SELECT x FROM %T" \
            "SELECT x FROM %T PREWHERE x" \
            "SELECT x FROM %T PREWHERE x WHERE _table = 'plain'" \
            "EXPLAIN QUERY TREE SELECT length(arr) FROM %T"
        do
            same "$template" merge_plain_${child}_ $denied_early
        done
    done

    section "A user who can read a virtual column of that table is denied on its source"
    reader="$u_plain"
    same "SELECT x FROM %T PREWHERE x" merge_plain_buffer_ $denied_early

    section "A condition leaves out a view that the user cannot read"
    reader="$u_see"
    same "SELECT x FROM %T WHERE _table = 'plain'" merge_plain_mv_ $denied_early
}

section "The read is denied on the table behind a Buffer, an Alias or a materialized view"
reader="$u_show"
for prefix in nested_buffer_ alias_ mv_restricted_
do
    if [[ $prefix == mv_* ]]; then reader="$u_see"; fi
    for template in \
        "SELECT x FROM %T" \
        "SELECT x FROM %T PREWHERE x" \
        "SELECT arr.size0 FROM %T" \
        "SELECT * FROM %T SAMPLE 1 / 2" \
        "EXPLAIN SELECT x FROM %T" \
        "EXPLAIN QUERY TREE SELECT x FROM %T"
    do
        # shellcheck disable=SC2086
        same "$template" $prefix $denied_early
    done
done
reader="$u_none"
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

section "A missing definer of a view is an error only for a query that reads the view"
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "ALTER USER $u_none RENAME TO ${u_none}_renamed"
result "$u_plain" "SELECT x FROM merge_plain_mv_hid_mt"
result "$u_plain" "SELECT x FROM merge_plain_mv_renamed_dist ORDER BY x"
result "$u_see" "SELECT x FROM merge_plain_mv_hid_mt WHERE _table = 'plain'"
result "$u_full" "SELECT x FROM merge_plain_mv_hid_mt WHERE _table = 'plain'"
result "$u_full" "SELECT x FROM merge_plain_mv_hid_mt"
result "$u_full" "SELECT x FROM mv_renamed_dist"
result "$u_view" "SELECT x FROM mv_renamed_type ORDER BY x"
finish
