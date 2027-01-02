#!/usr/bin/env bash

# "A key expression column needs `SELECT` on the columns it is computed from"
# (docs/reference/functions/table-functions/mergeTreeIndex.mdx). A virtual column is legal in a sorting key
# (KeyDescription::getKeyFromAST analyzes the key over the columns *and* the virtuals), but it is not a column of the
# source table, so a key output computed from it alone is authorized by no source column at all, while a real column
# in the same key expression still needs its own grant. Such a table never gets a part, so its index has no granules.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06339_${CLICKHOUSE_DATABASE}"
user_without_grants="user2_06339_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user, $user_without_grants;
CREATE TABLE mt_virtual_key (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY (y, _part_offset, x + _part_offset);
CREATE USER $user, $user_without_grants;
GRANT SELECT(y) ON $CLICKHOUSE_DATABASE.mt_virtual_key TO $user;
"

function run_as()
{
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$1" -q "$2" 2>&1); then
        echo "$output"
    elif grep -q "ACCESS_DENIED" <<< "$output"; then
        echo "ACCESS_DENIED"
    else
        echo "UNEXPECTED"
    fi
}

function sum_of()
{
    run_as "$1" "SELECT sum(\`$2\`) FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virtual_key')"
}

echo "-- the table has no parts, so the index has no granules; the grant on the key column y reads it"
sum_of "$user" "y"
run_as "$user" "SELECT uniqExact(part_name) FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virtual_key')"

echo "-- the key output _part_offset is computed from a virtual column, so no source column authorizes it"
sum_of "$user" "_part_offset"

echo "-- the key output plus(x, _part_offset) is computed from x, so it needs the grant on x"
sum_of "$user" "plus(x, _part_offset)"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(x) ON $CLICKHOUSE_DATABASE.mt_virtual_key TO $user"
sum_of "$user" "plus(x, _part_offset)"

echo "-- a user without any grant on the table cannot read the index either"
sum_of "$user_without_grants" "_part_offset"
run_as "$user_without_grants" "SELECT count() FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virtual_key')"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS mt_virtual_key;
DROP USER IF EXISTS $user, $user_without_grants;
"
