#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Parser details of the logsql dialect (src/Parsers/LogsQL/ParserLogsQLQuery.cpp) that the
# other logsql tests leave untested:
#  * the ClickHouse lexer takes '#' for a comment only when a space or '!' follows it
#    (src/Parsers/Lexer.cpp), so a LogsQL comment such as `#errors` is an error token for
#    that lexer and the dialect has to skip such comments on the raw query text itself;
#  * `max_query_size = 0` means "no limit" for the parser (the `max_query_size &&` guards in
#    src/Parsers/Lexer.cpp and src/Interpreters/executeQuery.cpp), for the raw LogsQL scan too;
#  * the SQL SET escape of the dialect covers a complete standalone SET only, also when a
#    LogsQL comment and a line break follow the statement.
# Every query goes over HTTP, where one request carries exactly one statement, so the raw
# query text that the parser measures and scans ends with that statement.

$CLICKHOUSE_CLIENT -q "CREATE TABLE logs_06074 (\`_time\` DateTime, \`_msg\` String) ENGINE = MergeTree ORDER BY _time"
$CLICKHOUSE_CLIENT -q "INSERT INTO logs_06074 VALUES ('2024-01-01 00:00:00', 'disk read error'), ('2024-01-01 01:00:00', 'all good')"

LOGSQL_URL="${CLICKHOUSE_URL}&dialect=logsql&enable_logsql_dialect=1&logsql_table=logs_06074"

# A leading LogsQL comment that the ClickHouse lexer rejects is skipped before the query.
echo -n 'comment prefix: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary "#count the errors
error | count()"

# The same comment on its own leaves no query at all.
echo -n 'comment only: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary "#count the errors" |& grep -om1 SYNTAX_ERROR

# The limit switches off at 0, so the 36-byte query that a 20-byte budget rejects does run.
QUERY="error AND error AND error | count()"
echo -n 'budget of 20 bytes: '
${CLICKHOUSE_CURL} -sS "${LOGSQL_URL}&max_query_size=20" --data-binary "$QUERY" |& grep -om1 SYNTAX_ERROR
echo -n 'no budget: '
${CLICKHOUSE_CURL} -sS "${LOGSQL_URL}&max_query_size=0" --data-binary "$QUERY"

# Without logsql_table the dialect has no table to read from.
echo -n 'no table: '
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&dialect=logsql&enable_logsql_dialect=1" \
    --data-binary "error | count()" |& grep -om1 INVALID_SETTING_VALUE

# The SET escape is the way out of that, and it still applies when a LogsQL comment and a line
# break follow the statement: the table it assigns is used by the next query of the session.
SESSION_URL="${CLICKHOUSE_URL}&dialect=logsql&enable_logsql_dialect=1&session_id=s06074_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CURL} -sS "$SESSION_URL" --data-binary "SET logsql_table = 'logs_06074' #read the fixture
"
echo -n 'table from the SET escape: '
${CLICKHOUSE_CURL} -sS "$SESSION_URL" --data-binary "error | count()"

# A SET that does not cover the whole statement is not taken for the escape: the text is
# parsed as LogsQL, where '=' is not an operator.
echo -n 'SET with a LogsQL tail: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary "SET max_threads = 4 #not a standalone SET
error | count()" |& grep -om1 SYNTAX_ERROR

$CLICKHOUSE_CLIENT -q "DROP TABLE logs_06074"
