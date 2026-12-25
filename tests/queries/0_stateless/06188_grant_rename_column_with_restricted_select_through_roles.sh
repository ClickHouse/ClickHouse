#!/usr/bin/env bash

# `ALTER RENAME COLUMN` on a table and `SELECT` on a part of its columns are not granted together, see
# `06177_grant_rename_column_with_restricted_select`. A user gets its rights also from the roles that are granted
# to it, so the rule is about the rights of a user or a role together with its roles: a query is refused if it
# grants a role, or changes the rights of a role that somebody has, and brings a user or a role to this state.
# A user chooses which of its roles are active (`SET ROLE`), so a role with `SELECT` on the whole table does not
# make it right to have a role with `SELECT` on a part of the columns together with a role that may rename them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
users="u1_${db}, u2_${db}, u3_${db}, u4_${db}, u5_${db}, u6_${db}, u7_${db}"
roles="rename_${db}, plain_${db}, reader_${db}, outer_${db}, whole_${db}, full_${db}, part_${db}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${users}; DROP ROLE IF EXISTS ${roles}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "CREATE USER ${users}; CREATE ROLE ${roles}"

# Prints the name of the error, or the output of the query with the names of the test replaced.
function run()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "INVALID_GRANT|ACCESS_DENIED|SYNTAX_ERROR" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}" | sed "s/${db}/db/g"
    fi
}

run "GRANT ALTER RENAME COLUMN ON ${db}.t TO rename_${db}"

echo "--- SELECT on a part of the columns, then a role with RENAME COLUMN"
run "GRANT SELECT(a) ON ${db}.t TO u1_${db}"
run "GRANT rename_${db} TO u1_${db}"
run "SHOW GRANTS FOR u1_${db}"

echo "--- a role with RENAME COLUMN, then SELECT on a part of the columns"
run "GRANT rename_${db} TO u2_${db}"
run "GRANT SELECT(a) ON ${db}.t TO u2_${db}"
run "GRANT SELECT ON ${db}.t TO u2_${db}"
run "REVOKE SELECT(b) ON ${db}.t FROM u2_${db}"
run "SHOW GRANTS FOR u2_${db}"

echo "--- RENAME COLUMN for a role that a user with SELECT on a part of the columns has"
run "GRANT SELECT(a) ON ${db}.t TO u3_${db}"
run "GRANT plain_${db} TO u3_${db}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t TO plain_${db}"
run "GRANT ALTER ON ${db}.* TO plain_${db}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t2, INSERT ON ${db}.t TO plain_${db}"
run "SHOW GRANTS FOR plain_${db}"

echo "--- a role for a role"
run "GRANT SELECT(a) ON ${db}.t TO reader_${db}"
run "GRANT rename_${db} TO reader_${db}"
run "SHOW GRANTS FOR reader_${db}"

echo "--- a role for a role that a user with SELECT on a part of the columns has"
run "GRANT SELECT(a) ON ${db}.t TO u4_${db}"
run "GRANT outer_${db} TO u4_${db}"
run "GRANT rename_${db} TO outer_${db}"
run "SHOW GRANTS FOR outer_${db}"

echo "--- SELECT is revoked from a role, and the user may rename the columns with another role"
run "GRANT SELECT ON ${db}.t TO whole_${db}"
run "GRANT whole_${db}, rename_${db} TO u5_${db}"
run "REVOKE SELECT(b) ON ${db}.t FROM whole_${db}"
run "SHOW GRANTS FOR whole_${db}"
run "SHOW GRANTS FOR u5_${db}"

echo "--- a role with SELECT on the whole table does not help, because the user can activate the other roles without it"
run "GRANT SELECT ON ${db}.t TO full_${db}"
run "GRANT SELECT(a) ON ${db}.t TO part_${db}"
run "GRANT full_${db}, part_${db}, rename_${db} TO u6_${db}"
run "GRANT full_${db}, rename_${db} TO u6_${db}"
run "GRANT part_${db} TO u6_${db}"
run "SHOW GRANTS FOR u6_${db}"
run "GRANT full_${db}, part_${db} TO u7_${db}"
run "GRANT rename_${db} TO u7_${db}"
run "SHOW GRANTS FOR u7_${db}"
