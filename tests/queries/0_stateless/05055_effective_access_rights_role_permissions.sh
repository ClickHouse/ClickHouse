#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
role_a="ra_${CLICKHOUSE_TEST_UNIQUE_NAME}"
role_b="rb_${CLICKHOUSE_TEST_UNIQUE_NAME}"
db="db_${CLICKHOUSE_TEST_UNIQUE_NAME}"
base_url="${CLICKHOUSE_URL%%\?*}"

function admin()
{
    ${CLICKHOUSE_CURL} -fsS "${CLICKHOUSE_URL}" --data-binary "$1"
}

function cleanup()
{
    admin "DROP USER IF EXISTS ${user}"
    admin "DROP ROLE IF EXISTS ${role_a}, ${role_b}"
    admin "DROP DATABASE IF EXISTS ${db}"
}
trap cleanup EXIT

cleanup
admin "CREATE DATABASE ${db}"
admin "CREATE TABLE ${db}.seed (x UInt8) ENGINE = Memory"
admin "CREATE TABLE ${db}.target (x UInt8) ENGINE = Memory"
admin "CREATE ROLE ${role_a}, ${role_b}"
admin "CREATE USER ${user} IDENTIFIED WITH no_password"
admin "GRANT SELECT ON ${db}.seed TO ${user}"
admin "GRANT ${role_a}, ${role_b} TO ${user}"

# Keep four HTTP named sessions alive. The first two use the same role with
# different databases, exercising shared results across distinct access contexts.
session_urls=()
databases=("${CLICKHOUSE_DATABASE}" "${db}" "${db}" "${db}")
roles=("${role_a}" "${role_a}" "${role_b}" "${role_a}, ${role_b}")
for i in 0 1 2 3; do
    url="${base_url}?user=${user}&database=${databases[$i]}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_${i}&session_timeout=300"
    ${CLICKHOUSE_CURL} -fsS "${url}" --data-binary "SET ROLE ${roles[$i]}"
    session_urls+=("${url}&session_check=1")
done

# The last request uses a fresh connection with the user's default roles.
session_urls+=("${base_url}?user=${user}&database=${db}")

function check_sessions()
{
    local url allowed answer result=""
    for url in "${session_urls[@]}"; do
        allowed=$(${CLICKHOUSE_CURL} -fsS "${url}" --data-binary "CHECK GRANT SELECT ON ${db}.target")
        result+="${allowed}"
        answer=$(${CLICKHOUSE_CURL} -sS "${url}" --data-binary "SELECT count() FROM ${db}.target")
        if [[ "${allowed}" = "1" ]]; then
            test "${answer}" = "0"
        else
            [[ "${answer}" = *ACCESS_DENIED* ]]
        fi
    done
    echo "$1: ${result}"
}

check_sessions initial
admin "GRANT SELECT ON ${db}.target TO ${role_a}"
check_sessions grant_a
admin "REVOKE SELECT ON ${db}.target FROM ${role_a}"
check_sessions revoke_a
admin "GRANT SELECT ON ${db}.target TO ${role_b}"
check_sessions grant_b
admin "REVOKE SELECT ON ${db}.target FROM ${role_b}"
check_sessions revoke_b

# Direct grants change the user snapshot without changing the enabled roles.
admin "GRANT SELECT ON ${db}.target TO ${user}"
check_sessions user_grant
admin "REVOKE SELECT ON ${db}.target FROM ${user}"
check_sessions user_revoke

admin "GRANT SELECT ON ${db}.target TO ${role_a}"
check_sessions before_role_revoke
admin "REVOKE ${role_a} FROM ${user}"
check_sessions after_role_revoke
