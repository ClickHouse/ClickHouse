#!/usr/bin/env bash
# Tags: no-msan
# A chain of operators parses into a tree as deep as the chain, and the parser's recursion limit does not see that depth.
# The walks that the parser itself does over such a tree run before any depth limit, so they must not overflow the stack.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function check()
{
    if ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- | grep -q -E 'TOO_DEEP_RECURSION|TOO_DEEP_AST'
    then echo "$1 OK"; else echo "$1 FAIL"; fi
}

# A chain of 100000 is twice what overflows the stack in a release build. Longer chains take minutes to parse under MSan.

# The search for a free lambda argument name in the left operand of a comparison with `ALL` or `SOME` over an array.
python3 -c "print('SELECT ' + '1+' * 100000 + '1 < ALL([1])')" | check "all"

# The parser of `COPY` formats the inner query before the depth of the tree is checked.
python3 -c "print('COPY (SELECT (1, 2)' + '.1' * 100000 + ') TO STDOUT')" | check "copy"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
