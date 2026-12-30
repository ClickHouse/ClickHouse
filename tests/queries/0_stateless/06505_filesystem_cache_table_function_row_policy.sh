#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: a row policy on `system.filesystem_cache` is a server-wide side effect. While it exists, every other
# user is denied reads of that table (`throw_on_unmatched_row_policies` is enabled in the test config), so concurrently
# running tests would fail with `ACCESS_DENIED`.

# A row policy on `system.filesystem_cache` cannot be applied to `filesystemCache`, so a user whom it restricts is denied,
# both directly and through a table created from the table function, which is read with the querying user's row policies.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
policy="policy_${CLICKHOUSE_DATABASE}"
cache="cache_for_query_results"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP ROW POLICY IF EXISTS $policy ON system.filesystem_cache"
    $CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS $user"
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS cache_table"
}
# The row policy on `system.filesystem_cache` must never outlive the test, even if it fails early.
trap cleanup EXIT
cleanup

# The table is created by the default user, which has no row policy.
$CLICKHOUSE_CLIENT -m --query "
CREATE TABLE cache_table AS filesystemCache('$cache', 100, 1000000);
CREATE USER $user IDENTIFIED WITH no_password;
GRANT SELECT ON system.filesystem_cache TO $user;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.cache_table TO $user;
"

function check()
{
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$user" --query "$1" 2>&1); then
        echo "OK"
    elif grep -q "ACCESS_DENIED" <<< "$output" && grep -q "a row policy is applied on table system.filesystem_cache" <<< "$output"; then
        echo "ACCESS_DENIED"
    else
        echo "$output"
    fi
}

function check_reads()
{
    echo "$1"
    check "SELECT * FROM filesystemCache('$cache', 100, 1000000) FORMAT Null"
    check "SELECT * FROM ${CLICKHOUSE_DATABASE}.cache_table FORMAT Null"
}

check_reads "No row policy"

$CLICKHOUSE_CLIENT --query "CREATE ROW POLICY $policy ON system.filesystem_cache FOR SELECT USING 0 TO $user"
check_reads "Row policy which hides every row"

$CLICKHOUSE_CLIENT --query "ALTER ROW POLICY $policy ON system.filesystem_cache USING 1"
check_reads "Row policy which shows every row"
