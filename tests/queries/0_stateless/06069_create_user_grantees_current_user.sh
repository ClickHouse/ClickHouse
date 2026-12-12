#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: distributed_ddl_output_mode is none

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `GRANTEES CURRENT_USER` of `CREATE USER` / `ALTER USER` resolves to the user who issues the query, also with
# `ON CLUSTER`, where the DDL worker executes the query as its own user. The issuer is not `default`, so the
# check cannot pass by resolving to whoever the server or the DDL worker runs as.
issuer="issuer_${CLICKHOUSE_DATABASE}"
u1="u1_${CLICKHOUSE_DATABASE}"
u2="u2_${CLICKHOUSE_DATABASE}"
u3="u3_${CLICKHOUSE_DATABASE}"

CLICKHOUSE_CLIENT_NO_DDL_OUTPUT="${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${issuer}, ${u1}, ${u2}, ${u3}"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${issuer}"
${CLICKHOUSE_CLIENT} --query "GRANT CREATE USER, ALTER USER ON *.* TO ${issuer}"
${CLICKHOUSE_CLIENT} --query "GRANT CLUSTER ON *.* TO ${issuer}"

function check()
{
    local label=$1 user=$2 any=$3 list=$4 except=$5
    echo -n "${label}: "
    ${CLICKHOUSE_CLIENT} --query "SELECT grantees_any = ${any} AND grantees_list = ${list} AND grantees_except = ${except} FROM system.users WHERE name = '${user}'"
}

${CLICKHOUSE_CLIENT} --user "${issuer}" --query "CREATE USER ${u1} GRANTEES CURRENT_USER"
${CLICKHOUSE_CLIENT} --user "${issuer}" --query "CREATE USER ${u2} GRANTEES ANY EXCEPT CURRENT_USER"
check 'CREATE USER GRANTEES CURRENT_USER' "${u1}" 0 "['${issuer}']" "[]"
check 'CREATE USER GRANTEES ANY EXCEPT CURRENT_USER' "${u2}" 1 "[]" "['${issuer}']"

${CLICKHOUSE_CLIENT} --user "${issuer}" --query "ALTER USER ${u1} GRANTEES ANY EXCEPT CURRENT_USER"
${CLICKHOUSE_CLIENT} --user "${issuer}" --query "ALTER USER ${u2} GRANTEES CURRENT_USER"
check 'ALTER USER GRANTEES ANY EXCEPT CURRENT_USER' "${u1}" 1 "[]" "['${issuer}']"
check 'ALTER USER GRANTEES CURRENT_USER' "${u2}" 0 "['${issuer}']" "[]"

${CLICKHOUSE_CLIENT_NO_DDL_OUTPUT} --user "${issuer}" --query "CREATE USER ${u3} ON CLUSTER test_shard_localhost GRANTEES CURRENT_USER"
check 'CREATE USER ON CLUSTER GRANTEES CURRENT_USER' "${u3}" 0 "['${issuer}']" "[]"
${CLICKHOUSE_CLIENT_NO_DDL_OUTPUT} --user "${issuer}" --query "ALTER USER ${u3} ON CLUSTER test_shard_localhost GRANTEES ANY EXCEPT CURRENT_USER"
check 'ALTER USER ON CLUSTER GRANTEES ANY EXCEPT CURRENT_USER' "${u3}" 1 "[]" "['${issuer}']"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${issuer}, ${u1}, ${u2}, ${u3}"
