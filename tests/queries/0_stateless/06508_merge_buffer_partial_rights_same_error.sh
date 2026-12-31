#!/usr/bin/env bash
# Tags: shard

# A user reads a `Merge`, `Buffer`, `Alias`, `Distributed` table or a view, and has a right on some of the tables between it and a source
# on which they have no right. The answer is the same whether the source exists or not, and whatever its engine is.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_parallel_http_queries.lib
. "$CUR_DIR"/06505_parallel_http_queries.lib

own="${CLICKHOUSE_DATABASE}"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u_none="u_none_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_full="u_full_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_view="u_view_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_plain="u_plain_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_see="u_see_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_column="u_column_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_definition="u_definition_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_insert="u_insert_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_narrow="u_narrow_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    drop_objects "
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none, ${u_none}_renamed, $u_full, $u_show, $u_view, $u_plain, $u_see, $u_column, $u_definition, $u_insert, $u_narrow;
    "
}
trap cleanup EXIT

columns="(x UInt8, arr Array(UInt8))"

# The read of these tables is denied before their source is looked up.
denied_early="hid_mt hid_mem hid_absent"
tables=""
grants_show=""
grants_insert="SELECT ON $own.plain"
grants_see="SELECT ON $own.plain"
grants_column="SHOW COLUMNS(x) ON $own.merge_hid, SHOW COLUMNS(x) ON $own.merge_nodb"
grants_plain="SELECT ON $own.plain, SELECT ON $own.merge_plain_mv_renamed_dist"
for name in $denied_early
do
    tables+="
        CREATE TABLE $own.buffer_$name $columns ENGINE = Buffer($hid, ${name/hid_/src_}, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
        CREATE TABLE $own.nested_buffer_$name $columns ENGINE = Buffer($own, buffer_$name, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
        CREATE TABLE $own.alias_$name ENGINE = Alias($own, buffer_$name);
        CREATE TABLE $own.merge_buffer_$name $columns ENGINE = Merge('$own', '^buffer_$name\$');
        CREATE MATERIALIZED VIEW $own.mv_$name TO $own.buffer_$name DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
        CREATE MATERIALIZED VIEW $own.mv_restricted_$name TO $own.buffer_$name DEFINER = $u_see SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
        CREATE MATERIALIZED VIEW $own.mv_insert_$name TO $own.buffer_$name DEFINER = $u_insert SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
        CREATE MATERIALIZED VIEW $own.mv_direct_$name TO $hid.${name/hid_/src_} DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;"
    grants_show+=", SHOW TABLES ON $own.buffer_$name, SELECT ON $own.merge_buffer_$name, SELECT ON $own.nested_buffer_$name, SELECT ON $own.alias_$name"
    grants_see+=", SELECT ON $own.mv_restricted_$name, SELECT ON $own.mv_insert_$name"
    grants_insert+=", INSERT ON $own.buffer_$name"
    grants_column+=", SHOW COLUMNS(x) ON $own.buffer_$name, SHOW COLUMNS(x) ON $own.mv_$name, SHOW COLUMNS(x) ON $own.mv_direct_$name"
    grants_column+=", SELECT ON $own.nested_buffer_$name, SELECT ON $own.alias_$name, SELECT ON $own.merge_buffer_$name"
    # A right on a column that does not exist does not let the user read the table.
    grants_column+=", SELECT(no_such_column) ON $own.buffer_$name, SELECT(no_such_column) ON $own.mv_$name, SELECT(\`arr.no_such_subcolumn\`) ON $own.mv_direct_$name"
    grants_plain+=", SELECT(_table) ON $own.buffer_$name"
    for child in buffer nested_buffer alias merge_buffer mv
    do
        tables+="
            CREATE TABLE $own.merge_plain_${child}_$name $columns ENGINE = Merge('$own', '^(plain|${child}_$name)\$');"
        grants_see+=", SHOW TABLES ON $own.${child}_$name, SELECT ON $own.merge_plain_${child}_$name"
        grants_plain+=", SELECT ON $own.merge_plain_${child}_$name"
    done
done

${CLICKHOUSE_CLIENT} -mq "
    CREATE USER $u_none, $u_full, $u_show, $u_view, $u_plain, $u_see, $u_column, $u_definition, $u_insert, $u_narrow IDENTIFIED WITH no_password;
    CREATE DATABASE $hid;
    CREATE TABLE $hid.src_mt $columns ENGINE = MergeTree ORDER BY x SAMPLE BY x;
    CREATE TABLE $hid.src_mem $columns ENGINE = Memory;
    CREATE TABLE $hid.src_absent $columns ENGINE = Memory;
    INSERT INTO $hid.src_mt VALUES (1, [1]);
    INSERT INTO $hid.src_mem VALUES (1, [1]);
    CREATE TABLE $own.plain $columns ENGINE = MergeTree ORDER BY x;
    INSERT INTO $own.plain VALUES (1, [1]);
    CREATE TABLE $own.merge_hid $columns ENGINE = Merge('$hid', '^src');
    CREATE TABLE $own.merge_nodb $columns ENGINE = Merge('$absent_db', '^src');
    CREATE TABLE $own.dist_hid_mt $columns ENGINE = Distributed(test_shard_localhost, $hid, src_mt);
    CREATE TABLE $own.dist_hid_absent $columns ENGINE = Distributed(test_shard_localhost, $hid, src_absent);
    CREATE TABLE $own.dist_type_hid_mt (x String, arr Array(UInt8)) ENGINE = Distributed(test_shard_localhost, $hid, src_mt);

    $tables
    DROP TABLE $hid.src_absent;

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
    CREATE TABLE $own.buffer_visible $columns ENGINE = Buffer($own, plain, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
    CREATE MATERIALIZED VIEW $own.mv_subcolumn TO $own.buffer_visible DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    CREATE MATERIALIZED VIEW $own.mv_virtual TO $own.buffer_visible DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x, arr FROM $own.plain;
    GRANT SELECT(\`arr.size0\`) ON $own.mv_subcolumn, SELECT(_table) ON $own.mv_virtual TO $u_narrow;
    GRANT $grants_insert TO $u_insert;
    GRANT SELECT ON $own.mv_definer_dist, SELECT ON $own.mv_nobody_dist, SELECT ON $own.mv_definer_merge TO $u_view;
    GRANT SELECT ON $own.mv_definer_type, SELECT ON $own.mv_renamed_type TO $u_view;
    GRANT ${grants_show#, } TO $u_show;
    GRANT $grants_see TO $u_see;
    GRANT $grants_plain TO $u_plain;
    GRANT $grants_column TO $u_column;
    GRANT ${grants_column//(x)/} TO $u_definition;
    GRANT ALL ON $own.* TO $u_none, $u_full;
    GRANT ALL ON $hid.* TO $u_full;
"

# The error without the names of the tables, or the result.
function normalize()
{
    sed -E "s/ \(version .*//; s/DB::Exception: //; s/ Maybe you meant [^ ]+\?\.//; s/.*it's necessary to have the grant //; s/ \(Missing permissions: .*\)\.//; s/$hid|$absent_db/{db}/g; s/src_[a-z]+/{source}/g; s/(buffer|merge|alias|mv|dist)_[a-z_]+/{table}/g"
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

section "The user can read only a subcolumn or a virtual column of the view"
result "$u_narrow" "SELECT arr.size0 FROM mv_subcolumn"
result "$u_narrow" "SELECT _table FROM mv_virtual"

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

    section "A user who can read only a virtual column of that table is denied on its source"
    reader="$u_plain"
    same "SELECT x FROM %T PREWHERE x" merge_plain_buffer_ $denied_early

    section "A condition leaves out a view that the user cannot read"
    reader="$u_see"
    same "SELECT x FROM %T WHERE _table = 'plain'" merge_plain_mv_ $denied_early

    section "An exact count does not leave out a view that the user cannot read"
    same "SELECT count() FROM %T SETTINGS optimize_trivial_count_query = 1, apply_mutations_on_fly = 0, apply_patch_parts = 0" merge_plain_mv_ $denied_early
    same "SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '%T'" merge_plain_mv_ $denied_early
}

section "The read is denied on the table behind a Buffer, an Alias or a materialized view"
reader="$u_show"
for prefix in nested_buffer_ alias_ mv_restricted_ mv_insert_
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

section "The source is not named to a user who can see a column or the definition of the table, but cannot read it"
for reader in "$u_column" "$u_definition"
do
    for prefix in buffer_ mv_ mv_direct_ nested_buffer_ alias_ merge_buffer_
    do
        # shellcheck disable=SC2086
        same "SELECT x FROM %T" $prefix $denied_early
        # shellcheck disable=SC2086
        same "EXPLAIN QUERY TREE SELECT x FROM %T" $prefix $denied_early
    done
    same "SELECT x FROM %T" merge_ hid nodb
done
finish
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
