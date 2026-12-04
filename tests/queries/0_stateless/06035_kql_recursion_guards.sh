#!/usr/bin/env bash
# A KQL query that nests too deep must be rejected with an exception: every recursive path of
# the KQL parser and translator is bounded by `max_parser_depth` or by the stack size, and a
# deeply nested query is released without recursion.
# The queries go through HTTP, so that the server parses them and not the client.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="${CLICKHOUSE_URL}&dialect=kusto&enable_kusto_dialect=1"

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

echo '-- nesting built by a chain of let bindings, deeper than the parser recurses --'
# Each call of `f` wraps its argument in 300 pairs of parentheses, so `t300` nests 90000 levels deep.
let_chain()
{
    echo "let f = (T: (*)) { $(repeat '(' 300)T$(repeat ')' 300) };"
    echo 'let t0 = print x = 1;'
    for i in {1..300}; do echo "let t${i} = f(t$((i - 1)));"; done
}
{ let_chain; echo 't300 | count'; } | kql_error 'translated' ''
{ let_chain; echo 'print x = 1'; } | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-

# Here each level is used twice by the next one, so the nested expressions have several owners.
{
    echo 'let g = (T: (*)) { T | join (T) on x };'
    echo 'let t0 = print x = 1;'
    opening=$(repeat 'g(' 200)
    closing=$(repeat ')' 200)
    for i in {1..100}; do echo "let t${i} = ${opening}t$((i - 1))${closing};"; done
    echo 'print x = 1'
} | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-

echo '-- moderate nesting still works --'
{ echo -n 'print x = '; repeat '(' 100; echo -n '- - 1'; repeat ')' 100; } | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-
echo 'print x = ((1))' | ${CLICKHOUSE_CURL} -sS "${url}&max_parser_depth=0" --data-binary @-
