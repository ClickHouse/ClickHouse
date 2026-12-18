#!/usr/bin/env bash

# `ACCESS MANAGEMENT` lets a user manage the users and the roles. It does not let the user act as another user:
# `EXECUTE AS` gives everything the other user has, including the access to its data,
# so `IMPERSONATE` is a privilege of its own.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
manager="manager_${db}"
target="target_${db}"
created="created_${db}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${manager}, ${target}, ${created}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO t VALUES ('data');
    CREATE USER ${manager}, ${target};
    GRANT SELECT ON ${db}.t TO ${target};
    GRANT ACCESS MANAGEMENT ON *.* TO ${manager};
"

# Prints the name of the error, or the output of the query with the names of the test replaced.
function as_manager()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "${manager}" --send_logs_level=fatal "${@:2}" -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|READONLY" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}" | sed "s/${db}/db/g"
    fi
}

echo "--- the group of the privilege"
$CLICKHOUSE_CLIENT -q "SELECT privilege, parent_group FROM system.privileges WHERE privilege = 'IMPERSONATE'"

echo "--- ACCESS MANAGEMENT manages the users"
as_manager "CREATE USER ${created}"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${created}'"
as_manager "DROP USER ${created}"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${created}'"

echo "--- and does not act as another user"
as_manager "CHECK GRANT IMPERSONATE ON ${target}"
as_manager "EXECUTE AS ${target} SELECT * FROM ${db}.t"
as_manager "GRANT IMPERSONATE ON ${target} TO ${manager}"

echo "--- with IMPERSONATE"
$CLICKHOUSE_CLIENT -q "GRANT IMPERSONATE ON ${target} TO ${manager}"
as_manager "CHECK GRANT IMPERSONATE ON ${target}"
as_manager "EXECUTE AS ${target} SELECT * FROM ${db}.t"

echo "--- it is not for a readonly session"
as_manager "EXECUTE AS ${target} SELECT * FROM ${db}.t" --readonly 1
as_manager "EXECUTE AS ${target} SELECT * FROM ${db}.t" --readonly 2

# A user of the configuration file gets all the privileges, without `ACCESS MANAGEMENT` if `access_management` is not set.
# It must not get around that by acting as a user who manages the access.
echo "--- a user of the configuration file without access_management"
$CLICKHOUSE_CLIENT -q "
    SELECT countIf(access_type = 'SELECT') > 0, countIf(access_type = 'IMPERSONATE'), countIf(access_type = 'ACCESS MANAGEMENT')
    FROM system.grants WHERE user_name = 'session_log_test_xml_user'"
