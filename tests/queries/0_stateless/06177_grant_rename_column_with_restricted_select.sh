#!/usr/bin/env bash

# A user who may rename a column that it may not read, in a table where it may read other columns, can give the
# hidden column the name of a readable one and read it. So `ALTER RENAME COLUMN` on a table and `SELECT` on a part
# of its columns are not granted together, in whichever order: the first one has to be revoked,
# or `SELECT` has to be granted on the whole table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
reader="reader_${db}"
writer="writer_${db}"
other="other_${db}"
role="role_${db}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${reader}, ${writer}, ${other}; DROP ROLE IF EXISTS ${role}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "CREATE USER ${reader}, ${writer}, ${other}; CREATE ROLE ${role}"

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

echo "--- SELECT on a part of the columns, then RENAME COLUMN"
run "GRANT SELECT(a) ON ${db}.t TO ${reader}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t TO ${reader}"
run "GRANT ALTER ON ${db}.t TO ${reader}"
run "GRANT ALTER COLUMN ON ${db}.* TO ${reader}"
run "GRANT ALTER TABLE ON *.* TO ${reader}"
run "GRANT ALTER RENAME COLUMN(b) ON ${db}.t TO ${reader}"
run "GRANT CURRENT GRANTS(ALTER RENAME COLUMN ON ${db}.t) TO ${reader}"
echo "--- a column that the user reads may be renamed, and the other tables are not affected"
run "GRANT ALTER RENAME COLUMN(a) ON ${db}.t TO ${reader}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t2 TO ${reader}"
run "SHOW GRANTS FOR ${reader}"

echo "--- RENAME COLUMN, then SELECT on a part of the columns"
run "GRANT ALTER ON ${db}.* TO ${writer}"
run "GRANT SELECT(a) ON ${db}.t TO ${writer}"
run "GRANT SELECT ON ${db}.t TO ${writer}"
run "REVOKE SELECT(b) ON ${db}.t FROM ${writer}"
run "SHOW GRANTS FOR ${writer}"
echo "--- after RENAME COLUMN is revoked"
run "REVOKE ALTER RENAME COLUMN ON ${db}.t FROM ${writer}"
run "REVOKE SELECT(b) ON ${db}.t FROM ${writer}"
run "GRANT ALTER RENAME COLUMN ON ${db}.* TO ${writer}"
run "SHOW GRANTS FOR ${writer}"

echo "--- a role"
run "GRANT SELECT(a, b) ON ${db}.t TO ${role}"
run "GRANT ALTER ON ${db}.t TO ${role}"
run "SHOW GRANTS FOR ${role}"

echo "--- a query that is refused for one grantee changes nothing for the others"
run "GRANT ALTER RENAME COLUMN ON ${db}.t TO ${other}, ${reader}"
run "SHOW GRANTS FOR ${other}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t TO ${other}"
run "SHOW GRANTS FOR ${other}"

echo "--- SELECT on the whole table makes RENAME COLUMN possible"
run "GRANT SELECT ON ${db}.t TO ${reader}"
run "GRANT ALTER RENAME COLUMN ON ${db}.t TO ${reader}"
run "SHOW GRANTS FOR ${reader}"
