#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Settings profiles written by older versions can contain `dialect = 'prql'`. They must still load,
# and a session under such a profile must be able to switch to another dialect.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir}"

echo "--- a stored profile is read by the next start"
${CLICKHOUSE_LOCAL} --path "${dir}" -q "CREATE SETTINGS PROFILE p_prql SETTINGS dialect = 'prql'"
${CLICKHOUSE_LOCAL} --path "${dir}" -q "SHOW CREATE SETTINGS PROFILE p_prql"

echo "--- switching back in the client"
${CLICKHOUSE_CLIENT} -q "SET dialect = 'prql'; SET dialect = 'clickhouse'; SELECT 1"

echo "--- switching back in an HTTP session"
URL="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}"
${CLICKHOUSE_CURL} -sS "${URL}" -d "SET dialect = 'prql'"
${CLICKHOUSE_CURL} -sS "${URL}" -d "SET dialect = 'clickhouse'"
${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 1"

rm -rf "${dir}"
