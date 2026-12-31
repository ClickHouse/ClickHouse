#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
role_a="ra_${CLICKHOUSE_TEST_UNIQUE_NAME}"
role_b="rb_${CLICKHOUSE_TEST_UNIQUE_NAME}"
target="${CLICKHOUSE_DATABASE}.target"
session="${CLICKHOUSE_URL%%\?*}?user=${user}&database=${CLICKHOUSE_DATABASE}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}"

function admin()
{
    ${CLICKHOUSE_CURL} -fsS "${CLICKHOUSE_URL}" --data-binary "$1"
}

function cleanup()
{
    admin "DROP USER IF EXISTS ${user}"
    admin "DROP ROLE IF EXISTS ${role_a}, ${role_b}"
}
trap cleanup EXIT

function check_select()
{
    ${CLICKHOUSE_CURL} -fsS "${session}&session_check=1" --data-binary "CHECK GRANT SELECT ON ${target}"
}

cleanup
admin "CREATE ROLE ${role_a}, ${role_b}"
admin "CREATE USER ${user} IDENTIFIED WITH no_password"
admin "GRANT ${role_a}, ${role_b} TO ${user}"
${CLICKHOUSE_CURL} -fsS "${session}" --data-binary "SET ROLE ${role_a}, ${role_b}"
check_select

# Direct grants must refresh access without losing subsequent role updates.
admin "GRANT SELECT ON ${target} TO ${user}"
check_select
admin "REVOKE SELECT ON ${target} FROM ${user}"
check_select
admin "GRANT SELECT ON ${target} TO ${role_a}"
check_select

# Updating the removed role must not restore its `SELECT` privilege.
admin "REVOKE ${role_a} FROM ${user}"
check_select
admin "GRANT INSERT ON ${target} TO ${role_a}"
check_select
admin "GRANT SELECT ON ${target} TO ${role_b}"
check_select
admin "REVOKE SELECT ON ${target} FROM ${role_b}"
check_select
