#!/usr/bin/env bash
# Tags: no-darwin
# no-darwin: the file system is case-insensitive, and names that differ only in case need separate metadata files.

# With `enable_case_insensitive_syntax` a name that is not found as written is looked up ignoring case.
# A name on which the user has no right gets the same error as a missing name, and it does not affect the lookup.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
hid_db="${db}_Hid"
hid_db_lower="${db}_hid"
twin_db="${db}_Twin"
twin_db2="${db}_TWIN"
twin_db_lower="${db}_twin"
u_some="u_some_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_lower="u_lower_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP TABLE IF EXISTS $db.OneBuf, $db.OneTab, $db.onetab, $db.ONETAB, $db.HidTab, $db.TwoTab, $db.TWOTAB, $db.exact_tab, $db.HidJoin;
        DROP VIEW IF EXISTS $db.OneView, $db.HidView;
        DROP DATABASE IF EXISTS $hid_db;
        DROP DATABASE IF EXISTS $twin_db;
        DROP DATABASE IF EXISTS $twin_db2;
        DROP DATABASE IF EXISTS $twin_db_lower;
        DROP USER IF EXISTS $u_some, $u_lower, $u_show;
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE $hid_db;
    CREATE DATABASE $twin_db;
    CREATE DATABASE $twin_db2;
    CREATE DATABASE $twin_db_lower;

    CREATE TABLE $db.HidTab (x UInt8) ENGINE = Memory;
    CREATE TABLE $db.TwoTab (x UInt8) ENGINE = Memory;
    CREATE TABLE $db.TWOTAB (x UInt8) ENGINE = Memory;
    CREATE TABLE $db.exact_tab (x UInt8) ENGINE = Memory;
    CREATE TABLE $db.HidJoin (k UInt8, v UInt8) ENGINE = Join(ANY, LEFT, k);
    CREATE VIEW $db.HidView AS SELECT {p:UInt8} AS x;
    CREATE TABLE $hid_db.HidTab (x UInt8) ENGINE = Memory;

    CREATE TABLE $db.OneBuf (x UInt8) ENGINE = Buffer($hid_db, HidTab, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
    CREATE VIEW $db.OneView AS SELECT {p:UInt8} AS x;
    CREATE TABLE $db.OneTab (x UInt8) ENGINE = Memory AS SELECT 1;
    CREATE TABLE $db.onetab (x UInt8) ENGINE = Memory AS SELECT 2;
    CREATE TABLE $db.ONETAB (x UInt8) ENGINE = Memory AS SELECT 3;
    CREATE TABLE $twin_db.SomeTab (x UInt8) ENGINE = Memory AS SELECT 1;
    CREATE TABLE $twin_db2.SomeTab (x UInt8) ENGINE = Memory AS SELECT 2;
    CREATE TABLE $twin_db_lower.sometab (x UInt8) ENGINE = Memory AS SELECT 3;

    CREATE USER $u_some, $u_lower, $u_show IDENTIFIED WITH no_password;
    GRANT SELECT ON $db.OneTab TO $u_some;
    GRANT SELECT ON $db.OneView TO $u_some;
    GRANT SELECT ON $db.OneBuf TO $u_some;
    GRANT SELECT ON $twin_db.SomeTab TO $u_some;
    GRANT SELECT ON ${hid_db_lower}.* TO $u_lower;
    GRANT SELECT ON ${db}_nodb.* TO $u_lower;
    GRANT SHOW TABLES ON $hid_db.* TO $u_show;
"

function run()
{
    # A message has the typed name or its lower case. The name of the hidden table in its own case must stay visible.
    local user=$1 name=$2 query=$3 lower=${2,,}
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$user&enable_case_insensitive_syntax=1" -d "${query//NAME/$name}" \
        | sed -E "s/ \(version .*//; s/DB::Exception: //; s/$user/{user}/; s/Maybe you meant.*//; s/\b$db\.(${name#*.}|${lower#*.})\b/{db}.{name}/g; s/\b(${name#*.}|${lower#*.})\b/{name}/g; s/\b(${name%.*}|${lower%.*})\b/{db}/g"
}

function compare()
{
    local user=$1 query=$2 missing=$3 name answer
    shift 3
    answer=$(run "$user" "$missing" "$query")
    echo "$query: $answer"
    for name in "$@"
    do
        [[ "$(run "$user" "$name" "$query")" == "$answer" ]] || echo "$name differs: $(run "$user" "$name" "$query")"
    done
}

echo "-- Without a right a hidden table looks missing"
compare "$u_some" "SELECT * FROM NAME" missing HidTab hidtab twotab exact_tab
compare "$u_some" "SELECT * FROM NAME" "$db.missing" "$db.HidTab" "$db.hidtab" "$db.twotab" "$db.exact_tab"
compare "$u_some" "SELECT * FROM NAME" "${db}_nodb.hidtab" "$hid_db.HidTab" "${hid_db_lower}.hidtab" "${hid_db_lower}.missing"
compare "$u_some" "SELECT 1 IN NAME" missing HidTab twotab exact_tab
compare "$u_some" "SELECT NAME IN (1)" missing HidTab twotab exact_tab
compare "$u_some" "SELECT joinGet(NAME, 'v', 1)" missing HidJoin
compare "$u_some" "SELECT * FROM NAME(p = 1)" missing HidView hidview
compare "$u_some" "SELECT * FROM NAME(p = 1)" "$db.missing" "$db.HidView" "$db.hidview"
compare "$u_some" "SELECT * FROM NAME(p = 1)" "${db}_nodb.hidtab" "$hid_db.HidTab" "${hid_db_lower}.hidtab"

echo "-- A right on the name of a missing database does not tell that a database with this name in another case exists"
compare "$u_lower" "SELECT * FROM NAME" "${db}_nodb.hidtab" "${hid_db_lower}.hidtab"
compare "$u_lower" "SELECT * FROM NAME(p = 1)" "${db}_nodb.hidtab" "${hid_db_lower}.hidtab"

echo "-- Hidden names do not hide a readable one and do not make it ambiguous"
run "$u_some" OneTab "SELECT * FROM NAME"
run "$u_some" "$db.onetab" "SELECT * FROM NAME"
run "$u_some" "${twin_db_lower}.sometab" "SELECT * FROM NAME"
run "$u_some" oneview "SELECT * FROM NAME(p = 1)"
run "$u_some" "$db.oneview" "SELECT * FROM NAME(p = 1)"

echo "-- A table that is not a parameterized view is not a table function, whatever it reads"
run "$u_some" "$db.OneBuf" "SELECT * FROM NAME(p = 1)"
run "$u_some" "$db.onebuf" "SELECT * FROM NAME(p = 1)"

echo "-- With a right to see the names of the database the real name is told"
for name in hidtab missing
do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$u_show&enable_case_insensitive_syntax=1" -d "SELECT * FROM ${hid_db_lower}.$name" \
        | grep -oE "grant SELECT ON .*\(ACCESS_DENIED\)|UNKNOWN_TABLE"
done
