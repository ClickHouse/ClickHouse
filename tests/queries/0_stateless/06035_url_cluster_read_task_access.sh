#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Any native client can declare a secondary query and answer the read task request of `urlCluster` itself,
# so `READ ON URL` must be checked for the URL of the task, not only for the URL of the query.

user="u_${CLICKHOUSE_DATABASE}"
allowed="http://localhost:${CLICKHOUSE_PORT_HTTP}/allowed"
denied="http://localhost:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ ON URL('$allowed.*') TO $user;
"

python3 "$CUR_DIR"/06035_url_cluster_read_task_access.python "$user" "$allowed" "$denied"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
