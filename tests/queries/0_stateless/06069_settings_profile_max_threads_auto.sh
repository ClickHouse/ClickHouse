#!/usr/bin/env bash
# Tags: no-random-settings

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="${CLICKHOUSE_DATABASE}_u1"
profile="${CLICKHOUSE_DATABASE}_p1"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE IF EXISTS ${profile}"

${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${profile} SETTINGS max_final_threads = 0"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user} SETTINGS max_threads = 'auto', PROFILE ${profile}"

${CLICKHOUSE_CLIENT} -q "SELECT setting_name, startsWith(value, 'auto(') FROM system.settings_profile_elements WHERE (user_name = '${user}' OR profile_name = '${profile}') AND setting_name IS NOT NULL ORDER BY setting_name"
${CLICKHOUSE_CLIENT} -q "SHOW CREATE USER ${user}" | grep -c "max_threads = \\\\'auto\\\\'"

${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT name, startsWith(value, 'auto(') FROM system.settings WHERE name IN ('max_threads', 'max_final_threads') ORDER BY name"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE ${profile}"
