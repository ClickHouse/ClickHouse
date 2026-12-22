#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A long member access on an argument of a lambda in the function composition operator `|`
# is rejected with TOO_DEEP_RECURSION instead of overflowing the stack.
{ echo -n 'SELECT arrayMap(((a1, a2) -> a1'; rep '.x' 30000; echo -n ') | (x -> 1), [1], [1]) FORMAT Null'; } | $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_expanded_ast_elements=100000000" --data-binary @- | grep -c TOO_DEEP_RECURSION
{ echo -n 'SELECT arrayMap(((a1) -> a1'; rep '.x' 30000; echo -n ') | (x -> x) | (y -> 1), [1]) FORMAT Null'; } | $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_expanded_ast_elements=100000000" --data-binary @- | grep -c TOO_DEEP_RECURSION
{ echo -n 'SELECT arrayMap(((a1) -> arrayMap(arraySum(y -> a1'; rep '.x' 60000; echo -n ', [1]), [1])) | (z -> z), [1]) FORMAT Null'; } | $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_expanded_ast_elements=100000000" --data-binary @- | grep -c TOO_DEEP_RECURSION

# A short one still works.
{ echo -n 'SELECT arrayMap(((a1, a2) -> a1'; rep '.x' 100; echo -n ') | (x -> 1), [1], [1])'; } | $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_expanded_ast_elements=100000000" --data-binary @-
