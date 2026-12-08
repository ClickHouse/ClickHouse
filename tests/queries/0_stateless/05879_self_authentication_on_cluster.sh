#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: user manipulation is not supported there

# Self-service authentication changes are not allowed `ON CLUSTER`: the queued query finds the account by name
# when it is executed, so it could change an account recreated in the meantime.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="self_auth_on_cluster_${CLICKHOUSE_DATABASE}"

check()
{
    $CLICKHOUSE_CLIENT --query "
        DROP USER IF EXISTS $user;
        CREATE USER $user IDENTIFIED WITH sha256_password BY 'old';
        GRANT $1 ON *.* TO $user;
        GRANT CLUSTER ON *.* TO $user;"

    $CLICKHOUSE_CLIENT --user "$user" --password old --query "ALTER USER $user ON CLUSTER test_shard_localhost $2" 2>&1 \
        | grep -o -m1 "ACCESS_DENIED"
    $CLICKHOUSE_CLIENT --user "$user" --password old --query "SELECT 'old'"
    $CLICKHOUSE_CLIENT --user "$user" --password new --query "SELECT 'new'" 2>&1 | grep -o -m1 "AUTHENTICATION_FAILED"
}

check "ALTER USER SELF AUTHENTICATION" "IDENTIFIED WITH sha256_password BY 'new'"
check "ALTER USER SELF AUTHENTICATION" "ADD IDENTIFIED WITH sha256_password BY 'new'"
check "CREATE TOKEN" "ADD IDENTIFIED WITH sha256_password BY 'new'"

$CLICKHOUSE_CLIENT --query "DROP USER $user"
