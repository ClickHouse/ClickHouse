#!/usr/bin/env bash
# Tags: long, no-fasttest

# --dump-schema of a data path runs no command through a SQL user-defined function called on a column, nor through a structure
# read from a named collection, and does not resolve a table named by `IN` in a table-function structure.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# --dump-schema refuses input on stdin, whatever the test runner passes.
exec < /dev/null

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
cleanup()
{
    # A reader still blocked on the FIFO gets a line and goes on.
    timeout 5 bash -c 'echo x > "$0"' "$work/payload.csv" 2>/dev/null
    rm -rf "$work"
}
rm -rf "$work"
mkdir -p "$work"
trap cleanup EXIT
cd "$work" || exit 1

# Loads a source with a dictionary whose source runs a command, functions and named collections over it, and the given objects.
# A third and fourth argument replace text in the stored definition of d.t, as one written by other means can name a function.
# With `fifo` set, the file the source reads is a FIFO when the dump runs.
dump_with_commands() {
    local name=$1
    rm -rf "$work/src" "$work/ran"
    $CLICKHOUSE_LOCAL --path "$work/src" -n -q "
    CREATE DATABASE d;
    CREATE DICTIONARY d.rules (k UInt64, v UInt64) PRIMARY KEY k
        SOURCE(EXECUTABLE(COMMAND 'echo ran >> $work/ran; echo 1,7' FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE FUNCTION d_rule_plus AS x -> x + dictGetUInt64('d.rules', 'v', toUInt64(1));
    CREATE FUNCTION d_rule_of AS (x, y) -> x + dictGetUInt64('d.rules', 'v', y);
    CREATE FUNCTION d_rule_nested AS x -> d_rule_plus(x) + 1;
    CREATE FUNCTION d_rule_at AS x -> dictGetUInt64('d.rules', 'v', x);
    CREATE FUNCTION d_plus_one AS x -> x + 1;
    CREATE NAMED COLLECTION d_rule_source AS url = 'http://127.0.0.1:1/unused', format = 'TSV',
        structure = 'x UInt64 DEFAULT dictGetUInt64(''d.rules'', ''v'', toUInt64(1))';
    CREATE NAMED COLLECTION d_function_source AS url = 'http://127.0.0.1:1/unused', format = 'TSV',
        structure = 'k UInt64, x UInt64 DEFAULT d_rule_plus(k)';
    CREATE NAMED COLLECTION d_lookup_source AS url = 'http://127.0.0.1:1/unused', format = 'TSV',
        structure = 'k UInt64, x UInt64 DEFAULT dictGetUInt64(''d.rules'', ''v'', k)';
    CREATE NAMED COLLECTION d_late_source AS url = 'http://127.0.0.1:1/unused', format = 'TSV';
    $2;"
    if [ -n "$3" ]; then
        grep -qF "$3" "$work/src/metadata/d/t.sql" || echo "$name: the stored definition does not hold $3"
        sed -e "s/$3/$4/" "$work/src/metadata/d/t.sql" > "$work/t.sql"
        cat "$work/t.sql" > "$work/src/metadata/d/t.sql"
    fi
    # A FIFO without a writer blocks whoever reads it.
    if [ -n "$fifo" ]; then rm -f "$work/payload.csv"; mkfifo "$work/payload.csv"; fi
    rm -f "$work/ran"
    timeout 60 $CLICKHOUSE_LOCAL --path "$work/src" --dump-schema d > "$work/dump.sql" 2> "$work/dump.err"
    echo "$name: dump rc=$?"
    grep -o 'would [a-z ]* when the table is loaded' "$work/dump.err" | head -1
    echo "$name: table dumped: $(grep -c '^CREATE TABLE d.t ' "$work/dump.sql")"
    if [ -e "$work/ran" ]; then echo "$name: FAIL: a command ran"; else echo "$name: no command ran"; fi
}

source="'http://127.0.0.1:1/unused', 'TSV'"
table="CREATE TABLE d.t (ts DateTime, k UInt64"
lookup="dictGetUInt64('d.rules', 'v', k)"

echo '--- a SQL function called on a column whose body loads a dictionary on constants is refused ---'
dump_with_commands structure_function "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_rule_plus(k)')"
dump_with_commands structure_function_constant_argument "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_rule_of(k, toUInt64(1))')"
dump_with_commands structure_function_nested "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_rule_nested(k)')"
# CREATE stores a TTL, a projection or an index with the function inlined, so these definitions name it in the stored text only.
dump_with_commands ttl_function "$table) ENGINE = MergeTree ORDER BY k TTL ts DELETE WHERE k < d_rule_at(k)" \
    "k < $lookup" "k < d_rule_plus(k)"
dump_with_commands projection_function "$table, PROJECTION p (SELECT d_rule_at(k) ORDER BY k)) ENGINE = MergeTree ORDER BY k" \
    "SELECT $lookup" "SELECT d_rule_plus(k)"
dump_with_commands index_function "$table, INDEX i d_plus_one(k) TYPE minmax) ENGINE = MergeTree ORDER BY k" \
    "INDEX i k + 1" "INDEX i d_rule_plus(k)"

echo '--- a structure read from a named collection is checked as one in the statement ---'
dump_with_commands named_collection_structure "CREATE TABLE d.t AS url(d_rule_source)"
dump_with_commands named_collection_function "CREATE TABLE d.t AS url(d_function_source)"

echo '--- a table named by IN in a structure is refused before it infers its schema from a FIFO ---'
echo 1 > "$work/payload.csv"
fifo=1 dump_with_commands structure_in_table "CREATE TABLE d.f AS file('payload.csv');
    CREATE TABLE d.t AS url($source, 'k UInt64, b UInt8 DEFAULT k IN d.f')"

echo '--- a function whose lookup reads its column argument, a structure the statement overrides, or IN a column, is dumped ---'
dump_with_commands structure_function_lookup "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_rule_at(k)')"
dump_with_commands structure_function_column_argument "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_rule_of(toUInt64(1), k)')"
dump_with_commands structure_function_plain "CREATE TABLE d.t AS url($source, 'k UInt64, x UInt64 DEFAULT d_plus_one(k)')"
dump_with_commands ttl_function_lookup "$table) ENGINE = MergeTree ORDER BY k TTL ts DELETE WHERE k < d_plus_one(k)" \
    "k < (k + 1)" "k < d_rule_at(k)"
dump_with_commands named_collection_lookup "CREATE TABLE d.t AS url(d_lookup_source)"
dump_with_commands named_collection_overridden "CREATE TABLE d.t AS url(d_late_source, structure = 'k UInt64');
    ALTER NAMED COLLECTION d_late_source SET structure = 'x UInt64 DEFAULT dictGetUInt64(''d.rules'', ''v'', toUInt64(1))'"
dump_with_commands structure_in_column "CREATE TABLE d.t AS url($source, 'k UInt64, a Array(UInt64), b UInt8 DEFAULT k IN a')"
