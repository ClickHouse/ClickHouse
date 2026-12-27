#!/usr/bin/env bash
# The Trino dialect translates nested constructs recursively and then walks the parsed query recursively.
# Neither sees the depth limits of the parser, so both must end in an exception and not in a stack overflow.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TRINO_URL="${CLICKHOUSE_URL}&enable_trino_dialect=1&dialect=trino"

function check()
{
    if ${CLICKHOUSE_CURL} -sS "${TRINO_URL}" --data-binary @- | grep -q -E 'TOO_DEEP_RECURSION|TOO_DEEP_AST'
    then echo "$1 OK"; else echo "$1 FAIL"; fi
}

# The translator.
python3 -c "print('SELECT ' + 'CAST(' * 16000 + '1' + ' AS BIGINT)' * 16000)" | check "nested cast"

# The mapping of function names. The parser of `INSERT` does not check the depth of the tree before it.
python3 -c "print('INSERT INTO FUNCTION null(' + '1+' * 100000 + '1) VALUES (1)')" | check "operator chain"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
