#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: user manipulation is not supported there

# `CREATE TOKEN` does not authorize `ALTER USER ... IN <storage> ADD IDENTIFIED`: with an explicit storage the
# name may resolve to a different account than the authenticated one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="self_auth_storage_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH sha256_password BY 'old';
    GRANT CREATE TOKEN ON *.* TO $user;"

storage=$($CLICKHOUSE_CLIENT --query "SELECT storage FROM system.users WHERE name = '$user'")

$CLICKHOUSE_CLIENT --user "$user" --password old \
    --query "ALTER USER $user IN $storage ADD IDENTIFIED WITH sha256_password BY 'new'" 2>&1 \
    | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "$user" --password old --query "SELECT 'old'"
$CLICKHOUSE_CLIENT --user "$user" --password new --query "SELECT 'new'" 2>&1 | grep -o -m1 "AUTHENTICATION_FAILED"

$CLICKHOUSE_CLIENT --query "DROP USER $user"
