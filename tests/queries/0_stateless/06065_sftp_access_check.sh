#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no libssh.

# The `sftp` table function requires `READ ON SFTP`. The access is checked before connecting,
# so a closed port (nothing listens on port 1) is enough: without the grant the query fails with `ACCESS_DENIED`,
# and with it, it tries to connect and fails with `SSH_EXCEPTION`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06065_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TEMPORARY TABLE ON *.* TO $user"

function check()
{
    $CLICKHOUSE_CLIENT --user "$user" -q "$1" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|SSH_EXCEPTION' || echo "no error"
}

select_query="SELECT * FROM sftp('sftp://127.0.0.1:1/data.csv', 'user', 'password', 'CSV', 'a String')"
describe_query="DESCRIBE TABLE sftp('sftp://127.0.0.1:1/data.csv', 'user', 'password', 'CSV')"

echo "without the grant"
check "$select_query"
check "$describe_query"

$CLICKHOUSE_CLIENT -q "GRANT READ ON SFTP TO $user"

echo "with the grant"
check "$select_query"
check "$describe_query"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
