#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the test creates row policies on `system.macros`, `system.server_settings`, `system.merge_tree_settings`
# and `system.disks`. While they exist, every other user is denied reading these tables and calling `getMacro`,
# `getServerSetting`, `getMergeTreeSetting` and `filesystemCapacity` (`throw_on_unmatched_row_policies` is enabled in
# the test config), so concurrently running tests would fail with `ACCESS_DENIED`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user_name="${CLICKHOUSE_DATABASE}_test_user_05961"
no_grant_user_name="${CLICKHOUSE_DATABASE}_test_user_05961_no_grant"
unmatched_user_name="${CLICKHOUSE_DATABASE}_test_user_05961_unmatched"
macros_policy="${CLICKHOUSE_DATABASE}_policy_05961_macros"
server_settings_policy="${CLICKHOUSE_DATABASE}_policy_05961_server_settings"
merge_tree_settings_policy="${CLICKHOUSE_DATABASE}_policy_05961_merge_tree_settings"
disks_policy="${CLICKHOUSE_DATABASE}_policy_05961_disks"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
    DROP ROW POLICY IF EXISTS $macros_policy ON system.macros;
    DROP ROW POLICY IF EXISTS $server_settings_policy ON system.server_settings;
    DROP ROW POLICY IF EXISTS $merge_tree_settings_policy ON system.merge_tree_settings;
    DROP ROW POLICY IF EXISTS $disks_policy ON system.disks;
    DROP USER IF EXISTS $user_name, $no_grant_user_name, $unmatched_user_name;
    "
}

trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
CREATE USER $user_name IDENTIFIED WITH plaintext_password BY 'password';
CREATE USER $no_grant_user_name IDENTIFIED WITH plaintext_password BY 'password';
CREATE USER $unmatched_user_name IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT(macro, substitution) ON system.macros TO $user_name, $unmatched_user_name;
GRANT SELECT(name, value) ON system.server_settings TO $user_name, $unmatched_user_name;
GRANT SELECT(name, value) ON system.merge_tree_settings TO $user_name, $unmatched_user_name;
GRANT SELECT(name, total_space) ON system.disks TO $user_name, $unmatched_user_name;
GRANT SELECT ON system.clusters TO $user_name;
"

# Prints which check rejected the query: the grant, the row policy, or no policy for the user on a table with policies.
function run_as()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$1" --password "password" -q "$2" 2>&1)
    if echo "$output" | grep -q "Not enough privileges"; then
        echo "ACCESS_DENIED: not enough privileges"
    elif echo "$output" | grep -q "because a row policy is applied on table"; then
        echo "ACCESS_DENIED: row policy"
    elif echo "$output" | grep -q "has row policies, but none of them are for the current user"; then
        echo "ACCESS_DENIED: unmatched row policy"
    else
        echo "$output"
    fi
}

# Each function must return the value the system table reports.
function check_values()
{
    echo "--- $1"
    run_as "$2" "SELECT getMacro('test') = (SELECT substitution FROM system.macros WHERE macro = 'test')"
    run_as "$2" "SELECT toString(getServerSetting('max_connections')) = (SELECT value FROM system.server_settings WHERE name = 'max_connections')"
    run_as "$2" "SELECT toString(getMergeTreeSetting('index_granularity')) = (SELECT value FROM system.merge_tree_settings WHERE name = 'index_granularity')"
    run_as "$2" "SELECT filesystemCapacity('default') = (SELECT total_space FROM system.disks WHERE name = 'default')"
}

# Each function must be rejected, also for a name that does not exist, so it does not reveal which names exist.
function check_denied()
{
    echo "--- $1"
    run_as "$2" "SELECT getMacro('test')"
    run_as "$2" "SELECT getMacro('nonexistent_macro_05961')"
    run_as "$2" "SELECT getServerSetting('max_connections')"
    run_as "$2" "SELECT getServerSetting('nonexistent_setting_05961')"
    run_as "$2" "SELECT getMergeTreeSetting('index_granularity')"
    run_as "$2" "SELECT getMergeTreeSetting('nonexistent_setting_05961')"
    run_as "$2" "SELECT filesystemCapacity('default')"
    run_as "$2" "SELECT filesystemCapacity('nonexistent_disk_05961')"
}

function set_policies()
{
    $CLICKHOUSE_CLIENT -q "
    CREATE ROW POLICY OR REPLACE $macros_policy ON system.macros USING $1 TO $user_name, $no_grant_user_name;
    CREATE ROW POLICY OR REPLACE $server_settings_policy ON system.server_settings USING $2 TO $user_name, $no_grant_user_name;
    CREATE ROW POLICY OR REPLACE $merge_tree_settings_policy ON system.merge_tree_settings USING $3 TO $user_name, $no_grant_user_name;
    CREATE ROW POLICY OR REPLACE $disks_policy ON system.disks USING $4 TO $user_name, $no_grant_user_name;
    "
}

check_values "grant, no row policy" "$user_name"

# The functions cannot apply a row policy, so they are rejected if one applies, even if it lets the row through.
set_policies "0" "0" "0" "0"
check_denied "grant, row policy USING 0" "$user_name"
run_as "$user_name" "SELECT count() FROM system.macros"
# `SHOW CLUSTER` expands macros, so it is rejected too, but only if the name has a macro.
run_as "$user_name" "SHOW CLUSTER '{test}'"
run_as "$user_name" "SHOW CLUSTER 'nonexistent_cluster_05961'"

set_policies "macro = 'test'" "name = 'max_connections'" "name = 'index_granularity'" "name = 'default'"
check_denied "grant, selective row policy" "$user_name"

# A row policy that is always true does not hide anything.
set_policies "1" "1" "1" "1"
check_values "grant, row policy USING 1" "$user_name"

# Every user can read the tables, so a row policy rejects the functions also for a user without grants.
# `system.disks` is not one of these tables, so the missing grant rejects `filesystemCapacity`.
set_policies "0" "0" "0" "0"
check_denied "no grant, row policy USING 0" "$no_grant_user_name"

# With `throw_on_unmatched_row_policies` (enabled in the test config), a user to whom none of the policies on the table
# apply cannot read the table, and so cannot use the functions either.
echo "--- grant, row policies only for other users"
run_as "$unmatched_user_name" "SELECT count() FROM system.macros"
run_as "$unmatched_user_name" "SELECT getMacro('test')"
run_as "$unmatched_user_name" "SELECT count() FROM system.server_settings"
run_as "$unmatched_user_name" "SELECT getServerSetting('max_connections')"
run_as "$unmatched_user_name" "SELECT count() FROM system.merge_tree_settings"
run_as "$unmatched_user_name" "SELECT getMergeTreeSetting('index_granularity')"
run_as "$unmatched_user_name" "SELECT count() FROM (SELECT total_space FROM system.disks)"
run_as "$unmatched_user_name" "SELECT filesystemCapacity('default')"
