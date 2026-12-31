#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: clears server-wide caches that the other tests of automatic parallel replicas rely on.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06525_$CLICKHOUSE_DATABASE"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} --query "CREATE USER $user IDENTIFIED WITH no_password"

${CLICKHOUSE_CLIENT} --query "EXPLAIN SYNTAX SYSTEM DROP AUTOMATIC PARALLEL REPLICAS CACHES"

# Without the privilege, both spellings are denied.
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM CLEAR AUTOMATIC PARALLEL REPLICAS CACHES -- { serverError ACCESS_DENIED }"
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM DROP AUTOMATIC PARALLEL REPLICAS CACHES -- { serverError ACCESS_DENIED }"

# The privilege of the command is enough, the group `SYSTEM DROP CACHE` is not needed.
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM DROP AUTOMATIC PARALLEL REPLICAS CACHES ON *.* TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM CLEAR AUTOMATIC PARALLEL REPLICAS CACHES" && echo "ok"
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM DROP AUTOMATIC PARALLEL REPLICAS CACHES" && echo "ok"

${CLICKHOUSE_CLIENT} --query "DROP USER $user"
