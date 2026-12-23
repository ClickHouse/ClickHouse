#!/usr/bin/env bash
# Tags: no-msan
# During parsing, `INSERT ... SELECT ... FORMAT` and `EXPLAIN ... INSERT ... SELECT` search the SELECT for the `input`
# table function. That happens before `max_ast_depth` and the access checks, so the search must not overflow the stack.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="u_${CLICKHOUSE_DATABASE}"

function check()
{
    if ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&$2" --data-binary @- | grep -q -E 'TOO_DEEP_RECURSION|TOO_DEEP_AST'
    then echo "$1 OK"; else echo "$1 FAIL"; fi
}

${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS ${USER_NAME};
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
    CREATE TABLE t_victim (x UInt64) ENGINE = Memory;
"

# The user has no grants.
echo "INSERT INTO t_victim SELECT 1 FORMAT TSV" \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${USER_NAME}" --data-binary @- | grep -o -m1 ACCESS_DENIED

python3 -c "print('INSERT INTO t_victim SELECT ' + '1+' * 300000 + '1 FORMAT TSV')" \
    | check "insert select format" "user=${USER_NAME}&max_query_size=2000000"
python3 -c "print('EXPLAIN PLAN INSERT INTO t_victim SELECT ' + '1+' * 300000 + '1')" \
    | check "explain insert select" "user=${USER_NAME}&max_query_size=2000000"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"

(python3 -c "print('INSERT INTO t_victim SELECT x + ' + '1+' * 20 + '1 FROM input(\'x UInt64\') FORMAT TSV')"; echo 1) \
    | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @-
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "INSERT INTO t_victim SELECT 1000 FORMAT TSV;"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT x FROM t_victim ORDER BY x"

${CLICKHOUSE_CLIENT} -q "DROP USER ${USER_NAME}"
