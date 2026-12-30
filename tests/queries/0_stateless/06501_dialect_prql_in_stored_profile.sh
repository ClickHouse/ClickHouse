#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Settings profiles written by older versions can contain `dialect = 'prql'`. They must still load,
# and a session under such a profile must be able to switch to another dialect.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="u_${CLICKHOUSE_DATABASE}"
profile="p_${CLICKHOUSE_DATABASE}"
rm -rf "${dir}"

echo "--- a stored profile is read by the next start"
${CLICKHOUSE_LOCAL} --path "${dir}" -q "CREATE SETTINGS PROFILE p_prql SETTINGS dialect = 'prql', allow_experimental_prql_dialect = 1"
${CLICKHOUSE_LOCAL} --path "${dir}" -q "SHOW CREATE SETTINGS PROFILE p_prql"

echo "--- switching back in the client"
${CLICKHOUSE_CLIENT} -q "SET dialect = 'prql'; SET dialect = 'clickhouse'; SELECT 1"

${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS ${user};
    DROP SETTINGS PROFILE IF EXISTS ${profile};
    CREATE SETTINGS PROFILE ${profile} SETTINGS dialect = 'prql', allow_experimental_prql_dialect = 1;
    CREATE USER ${user} SETTINGS PROFILE '${profile}'"

echo "--- switching back in the client under such a profile"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SET dialect = 'clickhouse'; SELECT 1, getSetting('enable_prql_dialect')"

echo "--- switching back in an HTTP session under such a profile"
URL="${CLICKHOUSE_URL}&user=${user}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}"
${CLICKHOUSE_CURL} -sS "${URL}" -d "SET dialect = 'clickhouse'"
${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 1, getSetting('enable_prql_dialect')"

${CLICKHOUSE_CLIENT} -q "
    DROP USER ${user};
    DROP SETTINGS PROFILE ${profile}"
rm -rf "${dir}"
