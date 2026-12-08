#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Token rewrite rules of the Trino dialect translation (src/Parsers/Trino/TrinoSyntaxTranslator.cpp).
# Expected behaviour: docs/concepts/features/configuration/settings/alternative-query-languages.mdx,
# section "Trino SQL": Trino syntax is translated to ClickHouse SQL, UNNEST becomes ARRAY JOIN and
# VALUES becomes a table; a construct the translation does not cover is reported as NOT_IMPLEMENTED
# with the supported forms, instead of being passed through and losing its meaning.
#
# The statements are sent over HTTP on purpose. The client parses the Trino text itself, so a
# construct the translation rejects would fail in the client and never reach the server; over HTTP
# the server is the side that parses and translates the query.
TRINO_URL="${CLICKHOUSE_URL}&dialect=trino&enable_trino_dialect=1"
function trino_query()
{
    $CLICKHOUSE_CURL -sS "${TRINO_URL}" --data-binary "$1"
}

# A comma-separated UNNEST is a cross join with the elements of the array, like CROSS JOIN UNNEST:
# the one row of the table pairs with both elements.
echo 'comma UNNEST'
trino_query "SELECT s.id, u.x FROM (VALUES (1, ARRAY[10, 20])) AS s(id, a), UNNEST(s.a) AS u(x) ORDER BY u.x"

# A plain JOIN (an inner join in Trino) with UNNEST and the always-true condition unnests the
# same two rows.
echo 'JOIN UNNEST'
trino_query "SELECT s.id, u.x FROM (VALUES (1, ARRAY[5, 6])) AS s(id, a) JOIN UNNEST(s.a) AS u(x) ON TRUE ORDER BY u.x"

# VALUES is also a table when it is an arm of a set operation. Trino set operations are DISTINCT
# by default, so the intersection of the rows 1, 2 with the row 2 is the single row 2.
echo 'INTERSECT VALUES'
trino_query "SELECT x FROM (VALUES 1, 2) AS t(x) INTERSECT VALUES 2"

# GROUP BY AUTO groups by every non-aggregated column of the select list; here by x, which gives
# the two groups 1 (two rows) and 2 (one row).
echo 'GROUP BY AUTO'
trino_query "SELECT x, count(*) FROM (VALUES 1, 1, 2) AS t(x) GROUP BY AUTO ORDER BY x"

# Row field expansion is translated when the expression is parenthesized: both fields of the row
# become columns.
echo 'row expansion'
trino_query "SELECT (ROW(1, 'a')).*"

# The two forms the token-level translation cannot rewrite are reported instead: a column alias
# list after .*, and .* after a primary that is neither parenthesized nor an identifier.
echo 'row expansion with an alias list'
trino_query "SELECT (ROW(1, 'a')).* AS (p, q)" | grep -om1 'NOT_IMPLEMENTED'
echo 'row expansion without parentheses'
trino_query "SELECT ROW(1, 'a').*" | grep -om1 'NOT_IMPLEMENTED'

# UNNEST is a relation of the FROM clause in Trino. In any other position the translation reports
# the forms it covers, rather than passing an UNNEST call on to ClickHouse, which has no such
# function.
echo 'UNNEST in the select list'
trino_query "SELECT UNNEST(ARRAY[1, 2])" | grep -om1 'NOT_IMPLEMENTED'
