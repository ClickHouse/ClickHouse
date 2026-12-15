#!/usr/bin/env bash

# `default_view_definer` names the definer of a view that states none. The name it supplies is the definer in
# every way a stated one is: it takes the `SET DEFINER` grant on that user, and it is written into the stored
# definition. Empty, it names no user at all: `ASTUserNameWithHost` builds an `ASTIdentifier` from the empty
# name, whose constructor asserts it is not empty, so a build with assertions stops there; a build without them
# asks for `SET DEFINER` on a user named by nothing, and reports that rather than the setting. It is refused
# instead, where the setting is applied.
#
# A refreshable materialized view is the one shape that still reaches those defaults from a `CREATE`: a view
# that states no `SQL SECURITY` keeps none with the shipped `ignore_empty_sql_security_in_create_view_query`.
# It refreshes with `APPEND`, because a refresh that replaces the target instead checks `DROP TABLE`,
# `CREATE TABLE`, `SELECT` and `INSERT` on it as the definer, which is a second thing to grant and nothing
# this test is about; and `EMPTY`, so no refresh runs while the test does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="creator_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${definer}, ${user}"
${CLICKHOUSE_CLIENT} -m -q "
CREATE USER ${definer}, ${user} IDENTIFIED WITH no_password;
CREATE TABLE ${db}.target (x UInt64) ENGINE = MergeTree ORDER BY x;
GRANT CREATE VIEW, SHOW TABLES, SHOW COLUMNS ON ${db}.* TO ${user};
GRANT SELECT, INSERT ON ${db}.target TO ${user};
"

# Prints the grant the create needed, or `accepted`. An unexpected error is printed whole, so that a failure
# of this test says what went wrong. Success is the exit status, not the absence of output: the client sends
# server logs at `CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL`, and a `Replicated` database answers a `CREATE` with a
# status row per host, either of which a create that went through would otherwise be read from.
function create_as_user()
{
    local output
    if output=$(${CLICKHOUSE_CLIENT} --user "${user}" --default_materialized_view_sql_security DEFINER \
        --default_view_definer "${definer}" \
        -q "CREATE MATERIALIZED VIEW ${db}.$1 REFRESH EVERY 1 HOUR APPEND TO ${db}.target EMPTY
            AS SELECT 1 AS x" 2>&1 >/dev/null)
    then
        echo 'accepted'
    elif echo "${output}" | grep -q 'SET DEFINER'; then
        echo 'needs SET DEFINER'
    else
        echo "${output}"
    fi
}

echo '--- a named default is the definer, so it takes the grant on that user'
create_as_user m_denied

echo '--- with the grant it is created, and stored as the definer'
${CLICKHOUSE_CLIENT} -q "GRANT SET DEFINER ON ${definer} TO ${user}"
create_as_user m_granted
${CLICKHOUSE_CLIENT} -q "
SELECT definer, position(create_table_query, 'SQL SECURITY DEFINER') > 0
    FROM system.tables WHERE database = '${db}' AND name = 'm_granted'
" | sed "s/${definer}/<definer>/"

echo '--- an empty default names no user, and is refused where the setting is applied'
output=$(${CLICKHOUSE_CLIENT} --default_view_definer '' --default_materialized_view_sql_security DEFINER \
    -q "CREATE MATERIALIZED VIEW ${db}.m_empty REFRESH EVERY 1 HOUR APPEND TO ${db}.target EMPTY
        AS SELECT 1 AS x" 2>&1)
echo "${output}" | grep -o -m1 'default_view_definer'
echo "${output}" | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}' AND name = 'm_empty'"

${CLICKHOUSE_CLIENT} -m -q "
DROP TABLE ${db}.m_granted SYNC;
DROP TABLE ${db}.target SYNC;
DROP USER ${definer}, ${user};
"
