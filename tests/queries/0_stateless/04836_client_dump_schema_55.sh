#!/usr/bin/env bash
# Tags: long, no-fasttest

# --dump-schema orders an eager dictionary after what its local `CLICKHOUSE` source reads when the source takes its keys
# from a named collection (`NAME`), and when a source string names a table without a database: such a name resolves in
# the database the source's query session starts in, not in the dictionary's, and a `WITH` subquery of that name is no table.
# A collection this session cannot read refuses the dump of a dictionary loaded at CREATE only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# --dump-schema refuses input on stdin, whatever the test runner passes.
exec < /dev/null

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work"
trap 'rm -rf "$work"' EXIT

# A session that may read the values of named collections.
cat > "$work/users.xml" <<EOF
<clickhouse>
    <profiles>
        <default><format_display_secrets_in_show_and_select>1</format_display_secrets_in_show_and_select></default>
    </profiles>
    <users>
        <default>
            <password></password>
            <profile>default</profile>
            <quota>default</quota>
            <named_collection_control>1</named_collection_control>
            <show_named_collections_secrets>1</show_named_collections_secrets>
        </default>
    </users>
    <quotas><default></default></quotas>
</clickhouse>
EOF
cat > "$work/secrets.xml" <<EOF
<clickhouse>
    <users_config>$work/users.xml</users_config>
    <display_secrets_in_show_and_select>1</display_secrets_in_show_and_select>
</clickhouse>
EOF

# Runs `prelude` (named collections) on a fresh source and a fresh target, creates `objects` in the source, dumps
# database `db`, prints the order of the dumped objects, and replays the dump into the target, all with the extra options.
round_trip() {
    local name=$1 prelude=$2 objects=$3 db=$4
    shift 4
    rm -rf "$work/src" "$work/dst"
    $CLICKHOUSE_LOCAL --path "$work/src" -n -q "$prelude $objects" "$@"
    $CLICKHOUSE_LOCAL --path "$work/src" --dump-schema "$db" "$@" > "$work/$name.sql" 2> "$work/$name.err"
    echo "$name: dump rc=$?"
    grep -o 'Code: [0-9]*. DB::Exception: [^(]*' "$work/$name.err" | sed 's/DB::Exception: //; s/ $//'
    grep -o 'Warning: .* depends on [^,]*' "$work/$name.err"
    [ -s "$work/$name.sql" ] || return
    echo "$name: order $(grep -o -E '^CREATE (TABLE|VIEW|DICTIONARY) [a-z]+\.[a-z_]+' "$work/$name.sql" | sed 's/.*\.//' | tr '\n' ' ' | sed 's/ $//')"
    [ -z "$prelude" ] || $CLICKHOUSE_LOCAL --path "$work/dst" -n -q "$prelude" "$@"
    $CLICKHOUSE_LOCAL --path "$work/dst" -n --queries-file "$work/$name.sql" "$@" > "$work/$name.out" 2>&1
    echo "$name: replay rc=$?"
    grep -o 'Code: [0-9]*' "$work/$name.out" | head -1
}

dictionary() {
    echo "CREATE DICTIONARY $1.aaa_dict (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE($2))
        LAYOUT(FLAT()) LIFETIME(0) ${3-SETTINGS(dictionary_lazy_load = 0)};"
}
# `zzz_src` is a view, so without an edge it comes after the dictionary in the dump.
in_d="CREATE DATABASE d; CREATE TABLE d.zzz_t (id UInt64, v UInt64) ENGINE = Memory;
    CREATE VIEW d.zzz_src AS SELECT id, v FROM d.zzz_t;"
in_default="CREATE TABLE default.base (id UInt64, v UInt64) ENGINE = Memory;
    CREATE TABLE default.zzz_t (id UInt64, v UInt64) ENGINE = Memory;
    CREATE VIEW default.zzz_src AS SELECT id, v FROM default.zzz_t;"
collection="CREATE NAMED COLLECTION nc_04836_55 AS host = 'localhost', db = 'd', table = 'zzz_src';"
query_collection="CREATE NAMED COLLECTION nc_04836_55 AS query = 'SELECT id, v FROM d.zzz_src';"

echo '--- the keys of a named collection ---'
round_trip name_table "$collection" "$in_d $(dictionary d "NAME nc_04836_55")" d --config-file "$work/secrets.xml"
round_trip name_query "$query_collection" "$in_d $(dictionary d "NAME nc_04836_55")" d --config-file "$work/secrets.xml"
round_trip name_override "$collection" "$in_d CREATE TABLE d.aab_other (id UInt64, v UInt64) ENGINE = Memory;
    $(dictionary d "NAME nc_04836_55 TABLE 'aab_other'")" d --config-file "$work/secrets.xml"

echo '--- a collection this session cannot read ---'
round_trip name_masked "$collection" "$in_d $(dictionary d "NAME nc_04836_55")" d
round_trip name_masked_lazy "$collection" "$in_d $(dictionary d "NAME nc_04836_55" "SETTINGS(dictionary_lazy_load = 1)")" d
# Without the setting, the server's `dictionaries_lazy_load` decides.
round_trip name_masked_server_lazy "$collection" "$in_d $(dictionary d "NAME nc_04836_55" "")" d
round_trip name_masked_server_eager "$collection" "$in_d $(dictionary d "NAME nc_04836_55" "")" d -- --dictionaries_lazy_load=0

echo '--- a table without a database in a source string ---'
round_trip where_subquery "" "$in_default $(dictionary default "DB 'default' TABLE 'base' WHERE 'id IN (SELECT id FROM zzz_src)'")" default
round_trip query_form "" "$in_default $(dictionary default "QUERY 'SELECT id, v FROM zzz_src'")" default
round_trip dictionary_setting "" "$in_default $(dictionary default "QUERY 'SELECT id, v FROM default.base'" \
    "SETTINGS(dictionary_lazy_load = 0, filter = 'id IN (SELECT id FROM zzz_src)')")" default
round_trip with_subquery "" "$in_default $(dictionary default \
    "DB 'default' TABLE 'base' WHERE 'id IN (WITH zzz_src AS (SELECT toUInt64(1) AS id) SELECT id FROM zzz_src)'")" default

echo '--- controls ---'
round_trip qualified_where "" "$in_d CREATE TABLE d.base (id UInt64, v UInt64) ENGINE = Memory;
    $(dictionary d "DB 'd' TABLE 'base' WHERE 'id IN (SELECT id FROM d.zzz_src)'")" d
round_trip table_without_db "" "$in_d $(dictionary d "TABLE 'zzz_src'")" d
