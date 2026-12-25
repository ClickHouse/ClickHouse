#!/usr/bin/env bash
# A KQL query that nests too deep must be rejected with an exception: the recursive paths of the
# KQL parser check the stack size, because the parser depth alone does not bound it.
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
    code=$(${CLICKHOUSE_CURL} -sS "${url}$2" --data-binary @- | grep -o -m1 -E 'TOO_DEEP|SYNTAX_ERROR')
    echo "$1 ${code:-NO_ERROR}"
}

echo '-- nested array indexes --'
{ echo -n 'print x = '; repeat '[' 250000; } | kql_error 'brackets' ''
{ echo -n 'print x = a'; repeat '[' 100000; echo -n '1'; repeat ']' 100000; } | kql_error 'index' ''

echo '-- nested subqueries --'
{ repeat 'T | where x in ((' 5000; echo -n 'T | project x'; repeat '))' 5000; } | kql_error 'subqueries' ''

echo '-- the stack is checked when the depth is unlimited --'
{ echo -n 'print x = '; repeat 'strcat(' 30000; echo -n "'a'"; repeat ')' 30000; } | kql_error 'function calls' '&max_parser_depth=0'
{ echo -n 'T'; repeat ' | join (T' 5000; repeat ')' 5000; echo ' on x'; } | kql_error 'joins' '&max_parser_depth=0'
{ repeat 'T | where x in ((' 5000; echo -n 'T | project x'; repeat '))' 5000; } | kql_error 'subqueries' '&max_parser_depth=0'

echo '-- moderate nesting still works --'
echo "print x = strcat(strcat('a', 'b'), 'c')" | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-
echo "print x = strcat(strcat('a', 'b'), 'c')" | ${CLICKHOUSE_CURL} -sS "${url}&max_parser_depth=0" --data-binary @-
