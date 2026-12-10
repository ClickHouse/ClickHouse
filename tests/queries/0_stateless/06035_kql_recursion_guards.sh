#!/usr/bin/env bash
# A KQL query that nests too deep must be rejected with an exception: every recursive path of
# the KQL parser and translator is bounded by `max_parser_depth` or by the stack size, and a
# deeply nested query is released without recursion.
# The queries go through HTTP, so that the server parses them and not the client.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="${CLICKHOUSE_URL}&dialect=kusto&allow_experimental_kusto_dialect=1"

# $1: text, $2: count. Prints the text `count` times.
repeat()
{
    yes "$1" | head -n "$2" | tr -d '\n'
}

# $1: label, $2: extra URL parameters. The query comes from stdin.
kql_error()
{
    local code
    code=$(${CLICKHOUSE_CURL} -sS "${url}$2" --data-binary @- | grep -o -m1 -E 'TOO_DEEP_RECURSION|TOO_DEEP_AST|SYNTAX_ERROR')
    echo "$1 ${code:-NO_ERROR}"
}

echo '-- a chain of unary operators --'
{ echo -n 'print x = '; repeat '-' 250000; echo '1'; } | kql_error 'minus' ''
{ echo -n 'print x = '; repeat 'not ' 60000; echo 'true'; } | kql_error 'not' ''

echo '-- a union whose operand is a union --'
{ repeat 'union ' 40000; echo 'T, T'; } | kql_error 'union source' ''
{ echo -n 'print x = 1 | '; repeat 'union ' 40000; echo 'T'; } | kql_error 'union operator' ''

echo '-- the stack is checked when the depth is unlimited --'
{ echo -n 'print x = '; repeat '-' 250000; echo '1'; } | kql_error 'minus' '&max_parser_depth=0'
{ echo -n 'print x = dynamic(['; repeat '-' 250000; echo '1])'; } | kql_error 'dynamic' '&max_parser_depth=0'
{ echo -n 'print x = '; repeat '(' 20000; echo -n '1'; repeat ')' 20000; } | kql_error 'parentheses' '&max_parser_depth=0'
{ echo -n 'print x = '; repeat 'abs(' 20000; echo -n '1'; repeat ')' 20000; } | kql_error 'function calls' '&max_parser_depth=0'
{ repeat '(' 100000; echo -n 'print x = 1'; repeat ')' 100000; } | kql_error 'tabular parentheses' '&max_parser_depth=0'

echo '-- nesting built by tabular functions, deeper than the parser recurses --'
# Each statement nests shallowly, because a TSan build allows only 5% of the stack to be used.
# $1: the body of `f0`. Every next function calls the previous one twice, so `t` nests 16384 bodies.
nested_calls()
{
    echo "let f0 = (T: (*)) { $1 };"
    for i in {1..14}; do echo "let f${i} = (T: (*)) { f$((i - 1))(f$((i - 1))(T)) };"; done
    echo 'let t0 = print x = 1;'
    echo 'let t = f14(t0);'
}
nested="$(repeat '(' 20)T$(repeat ')' 20)"
{ nested_calls "$nested"; echo 't | count'; } | kql_error 'translated' ''
{ nested_calls "$nested"; echo 'print x = 1'; } | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-
# Here `f0` uses its argument twice, so the nested expressions have several owners.
{ nested_calls "$nested | join (T) on x"; echo 'print x = 1'; } | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-

echo '-- moderate nesting still works --'
{ echo -n 'print x = '; repeat '(' 20; echo -n '- - 1'; repeat ')' 20; } | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-
echo 'print x = ((1))' | ${CLICKHOUSE_CURL} -sS "${url}&max_parser_depth=0" --data-binary @-
