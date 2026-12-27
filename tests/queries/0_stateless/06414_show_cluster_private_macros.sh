#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SHOW CLUSTER` expands only the macros that the user can read with `getMacro`, so the value of a private macro
# is not in the logs sent to the client. In the test config `test` is a private macro and `shard` is a public one.

user_name="${CLICKHOUSE_DATABASE}_user_06414"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user_name; CREATE USER $user_name"

function show_cluster()
{
    $CLICKHOUSE_CLIENT --user "$user_name" --send_logs_level debug -q "SHOW CLUSTER '$1'" 2>&1 \
        | grep -o -E "Hello, world!|WHERE cluster = '[^']*'|not in the server setting" | sort -u
}

echo "--- no grant on system.macros"
show_cluster "{test}"
show_cluster "{shard}"
show_cluster "{shard}_{test}"

echo "--- grant on system.macros"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.macros TO $user_name"
show_cluster "{test}"

$CLICKHOUSE_CLIENT -q "DROP USER $user_name"
