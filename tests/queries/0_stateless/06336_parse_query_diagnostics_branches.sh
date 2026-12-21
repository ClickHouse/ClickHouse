#!/usr/bin/env bash
# A query that arrives over HTTP is parsed by the server, so a malformed one reaches `tryParseQuery`
# with a `ParserDiagnostics` attached (`src/Parsers/parseQuery.cpp`); the client parses before it
# sends and never gets there. Those diagnostics tell `hideSecretsInQueryWithSyntaxError`
# (`src/Parsers/hideSecretsInUnparsedQuery.cpp`) where the parsable prefix of a query with a syntax
# error ends: in that prefix only what the AST says is secret is hidden and the other string literals
# are kept, as opposed to `hideSecretsInUnparsedQuery`, which hides every string literal of a text it
# cannot parse. That is how the secrets of such a query are hidden in the text that `log_queries`
# writes to `system.query_log` (docs/reference/settings/settings.md, `log_queries`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `log_queries=1` is what the last check below reads the log of. A test that sets it does not run in
# the Cloud harness (`restricted_functionalities` in `tests/clickhouse-test`), where `system.query_log`
# is local to a replica while the HTTP interface, unlike the native client, is not pinned to one.
# Whichever of the parser's paths reports a malformed query, the user gets SYNTAX_ERROR.
function code_of()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&log_queries=1&query_id=${CLICKHOUSE_DATABASE}_$1" -d "$2" | grep -o -m1 'SYNTAX_ERROR'
}

# The statement is empty: the text begins with the separator.
code_of empty '; SELECT 1 FROM'
# A token that the lexer rejects, behind an INSERT INTO prefix (where the parser looks for the data).
code_of lexical 'INSERT INTO t SELECT 1!'
# A closing bracket that matches nothing.
code_of bracket 'SELECT 1)'

# The password of a query that does not parse is hidden in the text logged for it, while the string
# literal that is not a secret is kept: the parser reports where the parsable prefix ends.
code_of secret "CREATE USER u_${CLICKHOUSE_DATABASE} IDENTIFIED WITH plaintext_password BY 'qwerty' HOST NAME 'keepme.example')"

# The row is written after the HTTP response has been sent, so read it in a loop (issue #84364).
# The count is 1 only if the password is gone while both the literal that is not a secret and the
# statement are kept: hiding the text as a whole, the way a text with no parsable prefix is hidden,
# would drop 'keepme.example' as well.
masked=0
attempt=0
while [ "$attempt" -lt 30 ]
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
    masked=$(${CLICKHOUSE_CLIENT} -q "
        SELECT countIf(position(query, 'qwerty') = 0
                   AND position(query, 'keepme.example') > 0
                   AND position(query, 'CREATE USER') > 0)
        FROM system.query_log
        WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_DATABASE}_secret'
          AND type = 'ExceptionBeforeStart' AND event_date >= yesterday()")
    [ "$masked" = 1 ] && break
    attempt=$((attempt + 1))
done
echo "$masked"
