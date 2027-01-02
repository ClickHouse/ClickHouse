#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A materialized view without a query, which only a malformed AST of the JSON dialect can be, is refused with `ON CLUSTER`
# as a syntax error, also when the initiator checks the tables of the query of a materialized view before the hosts run it.

# Not the database of the test: it may be a `Replicated` one, which refuses `ON CLUSTER` on its hosts.
db="${CLICKHOUSE_DATABASE}_c"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db} SYNC"
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${db} ENGINE = Atomic"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT CREATE TABLE ON ${db}.mv TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT CLUSTER ON *.* TO ${user}"

${CLICKHOUSE_CLIENT} --user "${user}" --enable_json_ast_dialect 1 --dialect clickhouse_json \
    --query "{\"type\":\"CreateQuery\",\"attach\":true,\"database\":\"${db}\",\"table\":\"mv\",\"cluster\":\"test_shard_localhost\",\"is_materialized_view\":true}" \
    2>&1 | grep -q "SYNTAX_ERROR" && echo "SYNTAX_ERROR"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = '${db}'"
