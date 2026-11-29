#!/usr/bin/env bash
# Tags: long, no-fasttest, no-replicated-database
# Tag no-replicated-database: the dump of a `Replicated` database names macros that the replaying `clickhouse-local` does not have.

# --dump-schema reads the structure string of a table created `AS` a table function: the dictionary or `Join` table that a
# default of the structure names is created before the table, and a default that needs a typing setting gets it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# --dump-schema refuses input on stdin, whatever the test runner passes.
exec < /dev/null

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work"
trap 'rm -rf "$work"' EXIT

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE zzz_src (k UInt64, v UInt64) ENGINE = Memory;
CREATE DICTIONARY zzz_rules (k UInt64, v UInt64) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'zzz_src' DB '${CLICKHOUSE_DATABASE}')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE zzz_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);"

# Creates `aaa_proxy` with the extra settings, dumps the test database with a client on default settings, replays the dump into a
# fresh `clickhouse-local`, and drops the table.
round_trip() {
    local name=$1 ddl=$2
    shift 2
    rm -rf "$work/dst"
    $CLICKHOUSE_CLIENT "$@" -q "$ddl"
    $CLICKHOUSE_CLIENT --dump-schema "${CLICKHOUSE_DATABASE}" > "$work/$name.sql" 2>"$work/$name.err"
    echo "$name: dump rc=$?"
    echo "$name: order $(grep -o -e '^CREATE DICTIONARY [^ ]*\.zzz_rules' -e '^CREATE TABLE [^ ]*\.aaa_proxy' -e '^CREATE TABLE [^ ]*\.zzz_join' \
        "$work/$name.sql" | sed 's/.*\.//' | tr '\n' ' ')"
    echo "$name: typing prefix $(grep -c '^SET allow_lossy_numeric_supertype = 1;' "$work/$name.sql")"
    grep -o "also need allow_lossy_numeric_supertype = 1 in the replaying server's settings profile" "$work/$name.err"
    $CLICKHOUSE_LOCAL --path "$work/dst" -n --queries-file "$work/$name.sql" > "$work/$name.out" 2>&1
    echo "$name: replay rc=$?"
    grep -o 'Code: [0-9]*' "$work/$name.out" | head -1
    $CLICKHOUSE_CLIENT -q "DROP TABLE aaa_proxy"
}

src="'http://127.0.0.1:1/unused', 'TSV'"
rule="dictGetUInt64(''${CLICKHOUSE_DATABASE}.zzz_rules'', ''v'', toUInt64(1))"

echo '--- what a structure default names is created first ---'
round_trip url_default "CREATE TABLE aaa_proxy (x UInt64) AS url($src, 'x UInt64 DEFAULT $rule')"
round_trip url_unqualified "CREATE TABLE aaa_proxy (x UInt64) AS url($src, 'x UInt64 DEFAULT dictGetUInt64(''zzz_rules'', ''v'', toUInt64(1))')"
round_trip url_computed "CREATE TABLE aaa_proxy (x UInt64) AS url($src, concat('x UInt64 DEFAULT ', '$rule'))"
round_trip generate_random "CREATE TABLE aaa_proxy (x UInt64) AS generateRandom('x UInt64 DEFAULT $rule')"
round_trip values_structure "CREATE TABLE aaa_proxy (x UInt64) AS values('x UInt64 DEFAULT $rule', 1)"
round_trip join_get "CREATE TABLE aaa_proxy (x UInt64) AS url($src, 'x UInt64 DEFAULT joinGet(zzz_join, ''v'', toUInt64(1))')"

echo '--- a structure default that needs a typing setting gets it ---'
typed="'k UInt64, x Float64 DEFAULT arraySum([toDecimal64(k, 2), 0.5])'"
round_trip url_typing "CREATE TABLE aaa_proxy (k UInt64, x Float64) AS url($src, $typed)" --allow_lossy_numeric_supertype=1
round_trip file_typing "CREATE TABLE aaa_proxy (k UInt64, x Float64) AS file('${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv', 'TSV', $typed)" \
    --allow_lossy_numeric_supertype=1

echo '--- a structure that reads columns, or needs no typing setting, replays as before ---'
round_trip plain "CREATE TABLE aaa_proxy (x UInt64) AS url($src, 'x UInt64, y UInt64 DEFAULT x + 1')"
round_trip column_lookup "CREATE TABLE aaa_proxy (k UInt64) AS url($src,
    'k UInt64, x UInt64 DEFAULT dictGetUInt64(''${CLICKHOUSE_DATABASE}.zzz_rules'', ''v'', k)')"
round_trip typing_plain "CREATE TABLE aaa_proxy (k UInt64, x Float64) AS url($src, 'k UInt64, x Float64 DEFAULT arraySum([k, 2])')" \
    --allow_lossy_numeric_supertype=1
