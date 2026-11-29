#!/usr/bin/env bash
# Tags: long

# --dump-schema reads the structure that a table created `AS` a table function takes from a named collection, as it reads one
# written in the call: the `Join` table that a default of it reads is created first, and a default that needs a typing setting
# gets it. A structure that the call overrides is read from the call instead, and a collection this session sees masked warns.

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

# Creates collection `nc` with `structure` and `d.aaa_proxy` with `columns` AS url(`arguments`) in a fresh source, dumps database
# `d` in a session that sees the collection's values when `visibility` is `shown`, and replays the dump into a fresh target.
round_trip() {
    local name=$1 visibility=$2 structure=$3 columns=$4 arguments=$5
    shift 5
    local collection="CREATE NAMED COLLECTION nc AS url = 'http://127.0.0.1:1/unused', format = 'TSV', structure = '$structure'"
    rm -rf "$work/src" "$work/dst"
    $CLICKHOUSE_LOCAL --config-file "$work/secrets.xml" --path "$work/src" --allow_lossy_numeric_supertype=1 -n -q "
        CREATE DATABASE d;
        CREATE TABLE d.zzz_src (k UInt64, v UInt64) ENGINE = Memory;
        CREATE DICTIONARY d.zzz_rules (k UInt64, v UInt64) PRIMARY KEY k
            SOURCE(CLICKHOUSE(TABLE 'zzz_src' DB 'd')) LAYOUT(FLAT()) LIFETIME(0);
        CREATE TABLE d.zzz_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
        $collection;
        CREATE TABLE d.aaa_proxy $columns AS url($arguments);"
    local options=()
    [ "$visibility" = shown ] && options=(--config-file "$work/secrets.xml")
    $CLICKHOUSE_LOCAL "${options[@]}" --path "$work/src" "$@" --dump-schema d > "$work/$name.sql" 2> "$work/$name.err"
    echo "$name: dump rc=$?"
    echo "$name: order $(grep -o -e '^CREATE DICTIONARY d\.zzz_rules' -e '^CREATE TABLE d\.aaa_proxy' -e '^CREATE TABLE d\.zzz_join' \
        "$work/$name.sql" | sed 's/.*\.//' | tr '\n' ' ')"
    echo "$name: typing prefix $(grep -c '^SET allow_lossy_numeric_supertype = 1;' "$work/$name.sql")"
    grep -o "also need allow_lossy_numeric_supertype = 1 in the replaying server's settings profile" "$work/$name.err"
    grep -o 'd.aaa_proxy may read its structure from named collection nc, whose values this session cannot read' "$work/$name.err"
    [ "$visibility" = shown ] || return
    { echo "$collection;"; cat "$work/$name.sql"; } > "$work/$name.replay.sql"
    $CLICKHOUSE_LOCAL --config-file "$work/secrets.xml" --path "$work/dst" -n --queries-file "$work/$name.replay.sql" \
        > "$work/$name.out" 2>&1
    echo "$name: replay rc=$?"
    grep -o 'Code: [0-9]*' "$work/$name.out" | head -1
}

join="k UInt64, x UInt64 DEFAULT joinGet(d.zzz_join, ''v'', toUInt64(1))"
typed="k UInt64, x Float64 DEFAULT arraySum([toDecimal64(k, 2), 0.5])"

echo '--- the structure of the collection orders the table and sets its typing settings ---'
round_trip collection_join_get shown "$join" "(k UInt64)" nc
round_trip collection_typing shown "$typed" "(k UInt64, x Float64)" nc --allow_lossy_numeric_supertype=1

echo '--- a structure that the call overrides is read from the call, not from the collection ---'
round_trip override shown "k UInt64" "(k UInt64)" "nc, structure = '$join'"
round_trip override_string_key shown "k UInt64" "(k UInt64)" "nc, 'structure' = '$join'"
round_trip override_masked masked "$join" "(k UInt64)" "nc, structure = 'k UInt64'"

echo '--- a collection whose values this session cannot read warns, and the dump goes on ---'
round_trip collection_masked masked "$join" "(k UInt64)" nc
round_trip collection_masked_typing masked "$typed" "(k UInt64, x Float64)" nc --allow_lossy_numeric_supertype=1

echo '--- a structure that reads nothing replays as before ---'
round_trip plain shown "k UInt64, y UInt64 DEFAULT k + 1" "(k UInt64)" nc
