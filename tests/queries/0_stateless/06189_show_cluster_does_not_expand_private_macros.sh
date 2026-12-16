#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `SHOW CLUSTER` expands for a user without the grant on `system.macros` only the public macros, so the value of
# another macro is neither in the result nor in the logs sent to the client. The test config has the private macro
# `test` with the value `Hello, world!`, and the public macro `shard` with the value `s1`. The case of a row policy
# on `system.macros` is in `05961_system_table_functions_row_policy`, which does not run in parallel.
user="user_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}; CREATE USER ${user}; GRANT SELECT ON system.clusters TO ${user}"

function show_cluster()
{
    $CLICKHOUSE_CLIENT --user "${user}" --send_logs_level debug -q "$1" 2>&1 \
        | grep -o -E "Hello, world!|cluster = '[^']*'|No macro '[^']*'" | sort -u
}

echo "private macro"
show_cluster "SHOW CLUSTER '{test}'"
echo "public macro"
show_cluster "SHOW CLUSTER '{shard}'"

echo "private macro with the grant on system.macros"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.macros TO ${user}"
show_cluster "SHOW CLUSTER '{test}'"

$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
