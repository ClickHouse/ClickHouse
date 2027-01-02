#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CREATE DATABASE` requires `TABLE ENGINE` on the name of the database engine, so `GRANT` and `REVOKE` must accept this name.

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}_db"

${CLICKHOUSE_CLIENT} -q "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE DATABASE ON ${db}.* TO ${user}"

echo "without the grant"
${CLICKHOUSE_CLIENT} --user "${user}" -q "CREATE DATABASE ${db} ENGINE = Atomic" 2>&1 | grep -om1 "TABLE ENGINE ON Atomic"

echo "with the grant"
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON Atomic, TABLE ENGINE ON Replicated TO ${user}"
${CLICKHOUSE_CLIENT} -q "SELECT access_type, access_object FROM system.grants WHERE user_name = '${user}' AND access_type = 'TABLE ENGINE' ORDER BY access_object"
${CLICKHOUSE_CLIENT} --user "${user}" -q "CREATE DATABASE ${db} ENGINE = Atomic"
${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.databases WHERE name = '${db}'"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${db}"

echo "after the revoke"
${CLICKHOUSE_CLIENT} -q "REVOKE TABLE ENGINE ON Atomic FROM ${user}"
${CLICKHOUSE_CLIENT} --user "${user}" -q "CREATE DATABASE ${db} ENGINE = Atomic" 2>&1 | grep -om1 "TABLE ENGINE ON Atomic"

echo "unknown engine"
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON NoSuchEngine TO ${user}" 2>&1 | grep -om1 "UNKNOWN_STORAGE"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
