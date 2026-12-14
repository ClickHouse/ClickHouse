#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user_name="${CLICKHOUSE_DATABASE}_test_user_05055"
column_user_name="${CLICKHOUSE_DATABASE}_test_user_05055_columns"

trap '$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user_name, $column_user_name"' EXIT

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user_name, $column_user_name;
CREATE USER $user_name IDENTIFIED WITH plaintext_password BY 'password';
CREATE USER $column_user_name IDENTIFIED WITH plaintext_password BY 'password';
"

function run_as()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$1" --password "password" -q "$2" 2>&1)
    if echo "$output" | grep -q "ACCESS_DENIED"; then
        echo "ACCESS_DENIED"
    else
        echo "$output"
    fi
}

function run_as_user()
{
    run_as "$user_name" "$1"
}

function run_as_column_user()
{
    run_as "$column_user_name" "$1"
}

# Every user can read `system.server_settings` and `system.merge_tree_settings`, so also `getServerSetting` and
# `getMergeTreeSetting`, which return the same values. The user below has no grants.
run_as_user "SELECT getServerSetting('mark_cache_policy') = (SELECT value FROM system.server_settings WHERE name = 'mark_cache_policy')"
run_as_user "SELECT toString(getMergeTreeSetting('index_granularity')) = (SELECT value FROM system.merge_tree_settings WHERE name = 'index_granularity')"

# The settings of the current session are not privileged.
run_as_user "SELECT toString(getSetting('max_block_size')) = (SELECT value FROM system.settings WHERE name = 'max_block_size')"

# Without the grant on `system.macros`, a user reads only the macros of the server setting `public_macros`,
# which are `replica`, `shard` and `cluster` by default, both in the table and with `getMacro`.
run_as_user "SELECT countIf(macro IN ('replica', 'shard')) = 2, countIf(macro NOT IN ('replica', 'shard', 'cluster')) FROM system.macros"
run_as_user "SELECT getMacro('replica') = (SELECT substitution FROM system.macros WHERE macro = 'replica')"
run_as_user "SELECT getMacro('shard') = (SELECT substitution FROM system.macros WHERE macro = 'shard')"
run_as_user "SELECT getMacro('test')"
run_as_user "SELECT getMacro('nonexistent_macro_05055')"

# The name is checked as `getMacro` reads it, so any constant expression naming a public macro works.
run_as_user "SELECT getMacro(toNullable('replica')) = (SELECT substitution FROM system.macros WHERE macro = 'replica')"
run_as_user "SELECT getMacro(toLowCardinality('replica')) = (SELECT substitution FROM system.macros WHERE macro = 'replica')"
run_as_user "SELECT getMacro((SELECT 'replica')) = (SELECT substitution FROM system.macros WHERE macro = 'replica')"
run_as_user "SELECT getMacro(toNullable('test'))"

# `system.completions` suggests only the macros the user can read.
run_as_user "SELECT countIf(word = 'replica'), countIf(word = 'test') FROM system.completions WHERE context = 'macro'"

# A grant on one of the two columns is not enough to read the other macros.
$CLICKHOUSE_CLIENT -q "GRANT SELECT(macro) ON system.macros TO $column_user_name"

run_as_column_user "SELECT count() FROM system.macros WHERE macro = 'test'"
run_as_column_user "SELECT getMacro('test')"

# A grant on the columns the mirrored query reads is enough, exactly as it is for the table itself.
$CLICKHOUSE_CLIENT -q "
GRANT SELECT(macro, substitution) ON system.macros TO $column_user_name;
GRANT SELECT ON system.macros TO $user_name;
"

run_as_column_user "SELECT getMacro('test') = (SELECT substitution FROM system.macros WHERE macro = 'test')"
run_as_user "SELECT getMacro('test') = (SELECT substitution FROM system.macros WHERE macro = 'test')"
run_as_user "SELECT countIf(word = 'replica'), countIf(word = 'test') FROM system.completions WHERE context = 'macro'"
