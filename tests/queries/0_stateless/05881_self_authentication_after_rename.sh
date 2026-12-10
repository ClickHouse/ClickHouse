#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `sha256_password` requires SSL, which the fast test build lacks

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A session keeps `ALTER USER SELF AUTHENTICATION` for its account after the account is renamed.

user="self_auth_rename_${CLICKHOUSE_DATABASE}"
renamed="${user}_renamed"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user, $renamed;
    CREATE USER $user IDENTIFIED WITH sha256_password BY 'old_password';
    GRANT ALTER USER ON $user TO $user;
    GRANT ALTER USER SELF AUTHENTICATION TO $user;"

# `ALTER USER ON $user` permits the rename but does not apply to the new name, so the second statement
# is authorized by `ALTER USER SELF AUTHENTICATION` alone.
$CLICKHOUSE_CLIENT --user "$user" --password old_password --query "
    ALTER USER $user RENAME TO $renamed;
    ALTER USER $renamed IDENTIFIED WITH sha256_password BY 'new_password';"

$CLICKHOUSE_CLIENT --user "$renamed" --password new_password --query "SELECT 1"

$CLICKHOUSE_CLIENT --query "DROP USER $renamed"
