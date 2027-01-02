#!/usr/bin/env bash
# A long sum is parsed without recursion into a deep tree, so `max_parser_depth` does not bound it.
# As an argument of a period function it must be rejected with an exception.
# The queries go through HTTP, so that the server parses them and not the client.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="${CLICKHOUSE_URL}&dialect=kusto&enable_kusto_dialect=1&max_query_size=1000000"

# $1: function, $2: number of terms
query()
{
    echo -n "print $1(datetime(2024-01-13)"
    yes ' + 0d' | head -n "$2" | tr -d '\n'
    echo ')'
}

for function in startofday endofday startofweek startofmonth endofmonth startofyear
do
    code=$(query "$function" 120000 | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @- | grep -o -m1 -E 'TOO_DEEP_RECURSION|TOO_DEEP_AST')
    echo "$function ${code:+rejected}"
done

query startofday 10 | ${CLICKHOUSE_CURL} -sS "$url" --data-binary @-
