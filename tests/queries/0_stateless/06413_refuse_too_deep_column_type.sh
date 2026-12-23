#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Array(Array(...(UInt8)...)) with $1 levels of Array.
function nested_array()
{
    local type="UInt8"
    for _ in $(seq "$1"); do type="Array($type)"; done
    echo "$type"
}

# OK, or the name of the error.
function run()
{
    local out
    if out=$($CLICKHOUSE_CLIENT -q "$1" 2>&1); then echo "OK"; else echo "$out" | grep -o -E '\([A-Z][A-Z_]+\)' | tail -1; fi
}

# Array(...(Array(Nested(y UInt8)))...) with $1 levels of Array.
function nested_array_of_nested()
{
    nested_array "$1" | sed 's/UInt8/Nested(y UInt8)/'
}

# The largest k for which the data type parser reads back the name "$1 k": defaultValueOfTypeName parses it like
# columns.txt is read.
function deepest()
{
    local lo=1 hi=400 mid
    while [ $((hi - lo)) -gt 1 ]; do
        mid=$(((lo + hi) / 2))
        if $CLICKHOUSE_CLIENT -q "SELECT defaultValueOfTypeName('$($1 $mid)') FORMAT Null" 2>/dev/null; then lo=$mid; else hi=$mid; fi
    done
    echo "$lo"
}

lo=$(deepest nested_array)
echo "limit found: $(( lo >= 70 && lo < 200 ))"
max_type=$(nested_array $lo)
over_type=$(nested_array $((lo + 1)))
# A literal of type $over_type, for a column whose type comes from its expression.
over_literal="$(printf '[%.0s' $(seq $((lo + 1))))1$(printf ']%.0s' $(seq $((lo + 1))))"

# `ADD COLUMN n Nested(x T)` stores `n.x Array(T)`, one level shallower than the declared name: take the deepest
# Array(T) that is read back, and check that the declared name itself is not.
k=$(deepest nested_array_of_nested)
nested_member=$(nested_array_of_nested $k)
nested_value=$(nested_array_of_nested $((k - 1)))
echo "-- premise of the Nested case: the declared name is too deep"
run "SELECT defaultValueOfTypeName('Nested(x $nested_value)') FORMAT Null" | sed -E 's/\((TOO_DEEP_AST|TOO_DEEP_RECURSION)\)/too deep/'

echo "-- at the limit: accepted, and read back after a reload"
run "CREATE TABLE t_max (a $max_type) ENGINE = MergeTree ORDER BY tuple()"
run "ALTER TABLE t_max ADD COLUMN b $max_type"
run "ALTER TABLE t_max ADD COLUMN n Nested(x $nested_value) SETTINGS flatten_nested = 1"
run "INSERT INTO t_max (a) VALUES ([])"
run "DETACH TABLE t_max"
run "ATTACH TABLE t_max"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_max"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_max'"
$CLICKHOUSE_CLIENT -q "SELECT type = '$nested_member' FROM system.columns WHERE database = currentDatabase() AND table = 't_max' AND name = 'n.x'"

echo "-- one level deeper: refused"
run "CREATE TABLE t_over (a $over_type) ENGINE = MergeTree ORDER BY tuple()"
run "CREATE TABLE t_over_alias (x UInt8, a ALIAS $over_literal) ENGINE = MergeTree ORDER BY tuple()"
run "ALTER TABLE t_max ADD COLUMN c $over_type"
run "ALTER TABLE t_max MODIFY COLUMN b $over_type"

echo "-- schema inference"
# Only one level too deep: under TSan, inferring a much deeper value runs out of stack before the check.
deep_json="{\"a\":$over_literal}"
run "CREATE TABLE t_inferred ENGINE = MergeTree ORDER BY tuple() AS SELECT a FROM format(JSONEachRow, '$deep_json')"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_inferred"
run "CREATE TABLE t_inferred ENGINE = MergeTree ORDER BY tuple() AS SELECT a FROM format(JSONEachRow, '{\"a\":[[[1]]]}')"
run "DETACH TABLE t_inferred"
run "ATTACH TABLE t_inferred"
$CLICKHOUSE_CLIENT -q "SELECT a FROM t_inferred"

echo "-- schema inference by the table engine"
echo "$deep_json" > "$USER_FILES_PATH/${CLICKHOUSE_TEST_UNIQUE_NAME}_deep.jsonl"
echo '{"a":[[[1]]]}' > "$USER_FILES_PATH/${CLICKHOUSE_TEST_UNIQUE_NAME}_shallow.jsonl"
run "CREATE TABLE t_file_deep ENGINE = File(JSONEachRow, '${CLICKHOUSE_TEST_UNIQUE_NAME}_deep.jsonl')"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_file_deep"
run "CREATE TABLE t_file_shallow ENGINE = File(JSONEachRow, '${CLICKHOUSE_TEST_UNIQUE_NAME}_shallow.jsonl')"
$CLICKHOUSE_CLIENT -q "SELECT a FROM t_file_shallow"
rm -f "$USER_FILES_PATH/${CLICKHOUSE_TEST_UNIQUE_NAME}_deep.jsonl" "$USER_FILES_PATH/${CLICKHOUSE_TEST_UNIQUE_NAME}_shallow.jsonl"

echo "-- refreshable materialized view with an inner table"
run "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR APPEND ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT a FROM format(JSONEachRow, '$deep_json')"

echo "-- an alias stores no columns: accepted over a view of a deeper type"
run "CREATE VIEW v_deep AS SELECT a FROM format(JSONEachRow, '$deep_json')"
run "CREATE TABLE t_alias ENGINE = Alias(v_deep)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_alias"

for t in t_alias v_deep mv t_file_shallow t_file_deep t_inferred t_over_alias t_over t_max; do
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $t"
done
