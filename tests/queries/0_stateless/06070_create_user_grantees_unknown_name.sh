#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
missing="missing_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"

${CLICKHOUSE_CLIENT} -q "CREATE USER ${user} GRANTEES ${missing}" 2>&1 | grep -m1 -o 'UNKNOWN_ROLE'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.users WHERE name = '${user}'"

${CLICKHOUSE_CLIENT} -q "CREATE USER ${user} GRANTEES ${user}"
${CLICKHOUSE_CLIENT} -q "CREATE USER OR REPLACE ${user} GRANTEES ANY EXCEPT ${missing}" 2>&1 | grep -m1 -o 'UNKNOWN_ROLE'
${CLICKHOUSE_CLIENT} -q "SELECT grantees_any, grantees_list = ['${user}'] FROM system.users WHERE name = '${user}'"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
