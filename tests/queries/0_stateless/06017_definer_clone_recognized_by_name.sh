#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ephemeral user that is the definer of a view gets a persistent clone named `<user>:definer`, which cannot log in.
# A user created with SQL with such a name is a regular user.

prefix="u06017_${CLICKHOUSE_DATABASE}"
sql_user="${prefix}_sql:definer"
taken="${prefix}_taken"
taken_clone="${taken}:definer"
ephemeral="${prefix}_ephemeral"
clone="${ephemeral}:definer"
regular="${prefix}_regular"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS \`${sql_user}\`, ${taken}, \`${taken_clone}\`, ${ephemeral}, \`${clone}\`, ${regular}, \`${regular}:definer\`, ${prefix}_renamed"
}
cleanup

user_count() { ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.users WHERE name = '$1'"; }

echo '-- a user created with SQL with the name of a clone is kept when its last view is dropped'
${CLICKHOUSE_CLIENT} -q "CREATE USER \`${sql_user}\` IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW v_sql DEFINER = \`${sql_user}\` SQL SECURITY DEFINER AS SELECT 1"
${CLICKHOUSE_CLIENT} -q "DROP TABLE v_sql"
user_count "${sql_user}"

echo '-- and the clone of an ephemeral user does not replace it'
${CLICKHOUSE_CLIENT} -q "CREATE USER ${taken} IN memory"
${CLICKHOUSE_CLIENT} -q "CREATE USER \`${taken_clone}\` IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW v_taken DEFINER = ${taken} SQL SECURITY DEFINER AS SELECT 1" 2>&1 | grep -o -m1 'ACCESS_ENTITY_ALREADY_EXISTS'
${CLICKHOUSE_CLIENT} -q "SELECT auth_type FROM system.users WHERE name = '${taken_clone}'"

echo '-- a clone is replaced when its user creates another view, and removed with the last view'
${CLICKHOUSE_CLIENT} -q "CREATE USER ${ephemeral} IN memory"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW v_clone_1 DEFINER = ${ephemeral} SQL SECURITY DEFINER AS SELECT 1"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW v_clone_2 DEFINER = ${ephemeral} SQL SECURITY DEFINER AS SELECT 1"
${CLICKHOUSE_CLIENT} -q "DROP TABLE v_clone_1"
user_count "${clone}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE v_clone_2"
user_count "${clone}"

echo '-- a user cannot be renamed to or from the name of a clone'
${CLICKHOUSE_CLIENT} -q "CREATE USER ${regular} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "ALTER USER ${regular} RENAME TO \`${regular}:definer\`" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "ALTER USER \`${sql_user}\` RENAME TO ${prefix}_renamed" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.users WHERE name IN ('${regular}', '${sql_user}')"

cleanup
