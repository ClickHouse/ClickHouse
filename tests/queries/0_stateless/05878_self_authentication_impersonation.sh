#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `sha256_password` requires SSL, which the fast test build lacks

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALTER USER SELF AUTHENTICATION` is only for the user who logged in: an impersonator must not change
# the authentication methods of the impersonated account.

target="self_auth_impersonation_target_${CLICKHOUSE_DATABASE}"
caller="self_auth_impersonation_caller_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $target, $caller;
    CREATE USER $target IDENTIFIED WITH sha256_password BY 'target_password';
    CREATE USER $caller IDENTIFIED WITH sha256_password BY 'caller_password';
    GRANT ALTER USER SELF AUTHENTICATION TO $target;
    GRANT IMPERSONATE ON $target TO $caller;"

as_caller()
{
    $CLICKHOUSE_CLIENT --user "$caller" --password caller_password -m --query "$1" 2>&1 | grep -o "ACCESS_DENIED" | head -1
}

login()
{
    $CLICKHOUSE_CLIENT --user "$target" --password "$1" --query "SELECT 1" 2>&1 | grep -o "^1$\|AUTHENTICATION_FAILED" | head -1
}

as_caller "EXECUTE AS $target ALTER USER $target IDENTIFIED WITH sha256_password BY 'attempted_password'"
as_caller "EXECUTE AS $target ALTER USER $target ADD IDENTIFIED WITH sha256_password BY 'attempted_password'"
as_caller "EXECUTE AS $target ALTER USER $target RESET AUTHENTICATION METHODS TO NEW"
as_caller "EXECUTE AS $target; ALTER USER $target IDENTIFIED WITH sha256_password BY 'attempted_password'"
login target_password
login attempted_password

# The target itself still holds the privilege.
$CLICKHOUSE_CLIENT --user "$target" --password target_password --query "ALTER USER $target IDENTIFIED WITH sha256_password BY 'new_password'"
login new_password

$CLICKHOUSE_CLIENT --query "DROP USER $target, $caller"
