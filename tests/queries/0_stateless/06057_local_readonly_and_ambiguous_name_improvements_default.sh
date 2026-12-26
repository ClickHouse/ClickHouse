#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# clickhouse-local enables `access_control_improvements.readonly_restricts_set_role` and
# `access_control_improvements.throw_on_ambiguous_user_or_role_names` by default; each can be disabled.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir}"

# Prints the error code name of the last error, or `allowed` when there is none.
function code()
{
    local out
    out=$(cat)
    if [ -z "${out}" ]; then
        echo "allowed"
    else
        echo "${out}" | grep -oE '\([A-Z_]+\)$' | tail -n 1 | tr -d '()'
    fi
}

echo -n "readonly SET ROLE: "
${CLICKHOUSE_LOCAL} -m -q "SET readonly = 1; SET ROLE NONE" 2>&1 | code

echo -n "readonly SET ROLE, readonly_restricts_set_role=0: "
${CLICKHOUSE_LOCAL} -m -q "SET readonly = 1; SET ROLE NONE" \
    -- --access_control_improvements.readonly_restricts_set_role=0 2>&1 | code

echo -n "ambiguous name: "
${CLICKHOUSE_LOCAL} --path "${dir}/on" -m -q "CREATE USER u; CREATE ROLE u; GRANT SELECT ON system.one TO u" 2>&1 | code

echo -n "ambiguous name, throw_on_ambiguous_user_or_role_names=0: "
${CLICKHOUSE_LOCAL} --path "${dir}/off" -m -q "CREATE USER u; CREATE ROLE u; GRANT SELECT ON system.one TO u" \
    -- --access_control_improvements.throw_on_ambiguous_user_or_role_names=0 2>&1 | code

rm -rf "${dir}"
