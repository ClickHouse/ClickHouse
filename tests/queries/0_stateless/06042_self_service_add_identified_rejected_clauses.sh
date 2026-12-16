#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: user manipulation is not supported there
# Tag no-replicated-database: CREATE USER is executed on all the replicas

# The `CREATE TOKEN` privilege "allows a user to add an authentication method to its own account",
# with `CREATE TOKEN` or "with the equivalent `ALTER USER <current user> ADD IDENTIFIED ...`
# statement, without being able to administer accounts otherwise"
# (docs/reference/statements/grant.mdx, the CREATE TOKEN paragraph of "Access Management"; the same
# sentence is in docs/reference/statements/create/token.mdx). So the privilege authorizes
# `ALTER USER ... ADD IDENTIFIED` only while the statement does nothing else to the account: next
# to any other clause of `ALTER USER`, or next to a second user name, the statement keeps
# requiring `ALTER USER`, and a user which holds only `CREATE TOKEN` is denied.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06042_${CLICKHOUSE_DATABASE}"
user2="u2_06042_${CLICKHOUSE_DATABASE}"

# All statements go over HTTP: spawning the clickhouse-client binary for each of them dominates
# the runtime of such a test under sanitizers (each start costs seconds).
function admin()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

function as_user()
{
    local password=$1
    shift
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&password=${password}" -d "$@"
}

# The name of the error code the statement fails with, run as the user; empty when it succeeds.
function error_code()
{
    as_user human_password "$1" 2>&1 | grep -m1 -o "ACCESS_DENIED" | head -n 1
}

# Runs `ALTER USER <the user> ADD IDENTIFIED ... <clause>` as the user itself and prints the clause
# with the error code. The generated names are replaced, so that the output is reproducible.
function add_identified_with_clause()
{
    echo "$1 -> $(error_code "ALTER USER ${user} ADD IDENTIFIED WITH plaintext_password BY 'x' $1")" |
        sed "s/${user}/user/g; s/${CLICKHOUSE_DATABASE}/db/g"
}

# The renamed name is dropped too: nothing below is expected to rename the user, but a user which
# leaks into the access storage of the server outlives the test.
function cleanup()
{
    admin "DROP USER IF EXISTS ${user}, ${user2}, ${user}_renamed"
}
trap cleanup EXIT

cleanup
admin "CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'human_password'"
admin "CREATE USER ${user2} IDENTIFIED WITH plaintext_password BY 'other_password'"
admin "GRANT CREATE TOKEN ON *.* TO ${user}"

echo "-- Every other clause of ALTER USER keeps requiring ALTER USER, next to ADD IDENTIFIED too"
add_identified_with_clause "RENAME TO ${user}_renamed"
add_identified_with_clause "ADD HOST LOCAL"
add_identified_with_clause "DROP HOST LOCAL"
add_identified_with_clause "DEFAULT ROLE NONE"
add_identified_with_clause "SETTINGS max_threads = 1"
add_identified_with_clause "GRANTEES NONE"
add_identified_with_clause "DEFAULT DATABASE ${CLICKHOUSE_DATABASE}"

echo "-- A statement which names a second user is denied, although one of the names is the user"
error_code "ALTER USER ${user}, ${user2} ADD IDENTIFIED WITH plaintext_password BY 'x'"

echo "-- The account is unchanged: the original name and method, and no clause of its own"
admin "SHOW CREATE USER ${user}" | sed "s/${user}/user/g"

echo "-- The same statement with no other clause is accepted and adds one method"
as_user human_password "ALTER USER ${user} ADD IDENTIFIED WITH plaintext_password BY 'added_password'"
admin "SHOW CREATE USER ${user}" | sed "s/${user}/user/g"

echo "-- Both the original password and the added one authenticate"
as_user human_password "SELECT 1"
as_user added_password "SELECT 1"
