#!/usr/bin/env bash
# Tags: no-parallel

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_05873_$CLICKHOUSE_DATABASE"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} --query "CREATE USER $user IDENTIFIED WITH no_password"

# Both spellings parse and run.
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR AI FUNCTION RESULT CACHE"
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP AI FUNCTION RESULT CACHE"
${CLICKHOUSE_CLIENT} --query "EXPLAIN SYNTAX SYSTEM DROP AI FUNCTION RESULT CACHE"

# A user without the grant is denied.
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM CLEAR AI FUNCTION RESULT CACHE -- { serverError ACCESS_DENIED }"

# With the grant, the user can run it.
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM DROP AI FUNCTION RESULT CACHE ON *.* TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM CLEAR AI FUNCTION RESULT CACHE"
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM DROP AI FUNCTION RESULT CACHE"
echo "ok"

${CLICKHOUSE_CLIENT} --query "DROP USER $user"
