#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: its replicated access storage replaces the local_directory and memory storages

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06134_${CLICKHOUSE_DATABASE}"
holder="h_06134_${CLICKHOUSE_DATABASE}"
role="r_06134_${CLICKHOUSE_DATABASE}"
profile="sp_06134_${CLICKHOUSE_DATABASE}"
user_policy="up_06134_${CLICKHOUSE_DATABASE}"
role_policy="rp_06134_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS ${user_policy}, ${role_policy} ON ${CLICKHOUSE_DATABASE}.t"
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}, ${holder}"
    ${CLICKHOUSE_CLIENT} --query "DROP ROLE IF EXISTS ${role}"
    ${CLICKHOUSE_CLIENT} --query "DROP SETTINGS PROFILE IF EXISTS ${profile}"
}
cleanup

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IN local_directory IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${user}"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY ${user_policy} ON t IN local_directory USING x = 1 TO ${user}"
${CLICKHOUSE_CLIENT} --query "CREATE ROLE ${role} IN local_directory"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${role}"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY ${role_policy} ON t IN local_directory USING x = 2 TO ${role}"
${CLICKHOUSE_CLIENT} --query "CREATE SETTINGS PROFILE ${profile} IN local_directory"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${holder} IN local_directory IDENTIFIED WITH no_password SETTINGS PROFILE ${profile}"
${CLICKHOUSE_CLIENT} --query "GRANT ${role} TO ${holder}"

# The moved entities keep their ids, so the entities left in local_directory must keep referencing them.
${CLICKHOUSE_CLIENT} --query "MOVE USER ${user} TO memory"
${CLICKHOUSE_CLIENT} --query "MOVE ROLE ${role} TO memory"
${CLICKHOUSE_CLIENT} --query "MOVE SETTINGS PROFILE ${profile} TO memory"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(storage) FROM system.users WHERE name = '${user}'"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(storage) FROM system.roles WHERE name = '${role}'"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(storage) FROM system.settings_profiles WHERE name = '${profile}'"

${CLICKHOUSE_CLIENT} --query "SELECT apply_to_list = ['${user}'] FROM system.row_policies WHERE short_name = '${user_policy}'"
${CLICKHOUSE_CLIENT} --query "SELECT apply_to_list = ['${role}'] FROM system.row_policies WHERE short_name = '${role_policy}'"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.role_grants WHERE user_name = '${holder}' AND granted_role_name = '${role}'"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.settings_profile_elements WHERE user_name = '${holder}' AND inherit_profile = '${profile}'"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT groupArray(x) FROM ${CLICKHOUSE_DATABASE}.t"
${CLICKHOUSE_CLIENT} --user "${holder}" --query "SELECT groupArray(x) FROM ${CLICKHOUSE_DATABASE}.t"

cleanup
