#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query that cannot be parsed has no AST to tell what is secret in it, while its text is written to the server log
# and to system.query_log, and a part of it is quoted in the message of the syntax error.
# This test checks that the secrets are hidden there:
# - in the part of the query before the syntax error - the values that are hidden in a query without a syntax error;
# - in the rest of the query - everything that is likely to be a secret.

# system.text_log is large, and what this test reads of it is bounded by the time of the test.
test_start=$(${CLICKHOUSE_CLIENT} --query "SELECT toUnixTimestamp(now())")

# The queries are sent over HTTP: clickhouse-client parses a query by itself, and does not send it if it cannot.
n=0
function run()
{
    n=$((n + 1))
    echo "--- $n"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_$(printf '%02d' $n)&log_queries=1&implicit_select=0${2:-}" --data-binary "$1" \
        | grep -o -E 'Syntax error.*|[A-Z_]+_IS_DISABLED|Substitution .* is not set' \
        | sed -E 's/\. (Maybe you meant|Expected)[ :].*//; s/ \((SYNTAX_ERROR|UNKNOWN_QUERY_PARAMETER)\).*//; s/[ .]+$//'
}

# The secret is before the syntax error: it is hidden as in a correct query, and the other literals are shown.
run "SELECT * FROM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_1') WHERE name = 'Alice' ORDER name"
run "CREATE USER u_05998 IDENTIFIED BY 'qwerty_05998_2' HOST LOCL"
run "CREATE NAMED COLLECTION c_05998 AS key1 = 'qwerty_05998_3', key2 = 'value' OVERIDABLE"
# The same value written in another way, and a literal that is not secret by itself, but is equal to a secret.
run "SELECT 'qwerty''05998_4' FROM remote('127.0.0.1', 'db', 'tbl', 'user', \$\$qwerty'05998_4\$\$) LIMIT"
# Only a part of the literal is secret in a correct query.
run "SELECT * FROM url('http://user:qwerty_05998_5@localhost:8123/', 'CSV') LIMIT"

# The query is completed to find its secrets: a bracket is closed, the keyword that the parser waits for is added.
run "SELECT * FROM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_6'"
run "INSERT INTO FUNCTION remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_7') (a, b) VALUS (1, 'qwerty_05998_7_data')"
# The part before the syntax error cannot be completed to a query: every string literal is hidden.
run "SELECT CASE WHEN 1 THEN 'not shown' FROM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_8')"

# The secret is after the syntax error: every string literal is hidden there.
run "SELECT * FRM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_9') WHERE name = 'Alice'"
run "CREATE USER u_05998 IDENTIFIED WITH sha256_pasword BY 'qwerty_05998_10'"
run "CREATE USR u_05998 IDENTIFIED BY \$\$qwerty_05998_11\$\$"
run "SELECT 1; CREATE USER u_05998 IDENTIFIED BY 'qwerty_05998_12'"
# The error is at the secret itself.
run "SELECT * FROM remote('127.0.0.1', 'db', 'tbl', 'user' 'qwerty_05998_13')"

# The secret is not a string literal.
run "CREATE USER u_05998 IDENTIFIED BY \"qwerty_05998_14\""
run "CREATE USER u_05998 IDENTIFIED BY qwerty_05998_15"
run "CREATE NAMED COLLECTION c_05998 AS url = 'shown', password = \"qwerty_05998_16\", secret_access_key = qwerty_05998_16a, port = 9000 x"

# A quote is not closed: it is unknown where the string literals are.
run "SELECT 'Alice FROM t WHERE password = 'qwerty_05998_17'"
run "CREATE USER u_05998 IDENTIFIED BY 'qwerty_05998_18"
# The same for a heredoc, and for a quote that is not closed after what the lexer takes for the end of the query.
run "CREATE USER u_05998 IDENTIFIED BY \$\$qwerty_05998_19"
run "SELECT * FROM t WHERE name = 'Alice AND password = 'qwerty_05998_20;x'"

# The query is parsed, but it fails before it is formatted for logging.
run "SELECT {x:UInt64} FROM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_21')"

# A query in another dialect, which quotes string literals with double quotes.
run "Customers | where Name == \"qwerty_05998_22\" and City == 'qwerty_05998_22a' | project" "&dialect=kusto&allow_experimental_kusto_dialect=1"

# No secrets: the query is logged as it is, up to the syntax error.
run "SELECT 'shown' AS a FROM t WHERE b = 'also shown' ORDER name 'not shown'"

# A string literal that the query is formatted without (the interval becomes a function of a number)
# is not in the log of a query without a syntax error, so it is hidden.
run "SELECT INTERVAL '1 day', 'shown' FROM remote('127.0.0.1', 'db', 'tbl', 'user', 'qwerty_05998_24') LIMIT"

# A quote is missing after 'user', and one more quote in the comment makes all the quotes paired:
# the lexer takes the secret for a word between two string literals.
run "SELECT * FROM remote('127.0.0.1', 'db', 'tbl', 'user, 'qwerty_05998_25') -- it's a comment"
# A heredoc with a tag is not closed: the lexer takes it for a word.
run "SELECT * FROM remote('127.0.0.1', 'db', 'tbl', 'user', \$pw\$qwerty_05998_26\$pw) WHERE"

# A secret without quotes is not necessarily one token: it is hidden up to the next whitespace.
run "CREATE USER u_05998 IDENTIFIED BY abc-qwerty_05998_27 HOST LOCAL"
run "CREATE USER u_05998 IDENTIFIED BY @qwerty_05998_28"
run "CREATE NAMED COLLECTION c_05998 AS password = abc-qwerty_05998_29, port = 9000 x"
# What the lexer takes for a comment is a part of such a secret too.
run "CREATE USER u_05998 IDENTIFIED BY abc--qwerty_05998_30 HOST LOCAL"

# The parser has read a clause with a secret and has dropped it, so the AST of the query has no secrets at all:
# the string literals that the AST does not have are hidden.
run "BACKUP TABLE t_05998 TO File('x') SETTINGS base_backup = S3('http://h/b', 'id', 'qwerty_05998_31'), base_backup = DEFAULT x"

# The names of secrets that the engines and the dictionary sources declare, and a value written after its name without `=`.
run "CREATE NAMED COLLECTION c_05998 AS x = 1 OVERIDABLEY, ssl_key_passphrase = qwerty_05998_32, datasource = qwerty_05998_32a"
run "CREATE DICTIONARY d_05998 (id UInt64) PRIMARY KEE id SOURCE(CLICKHOUSE(host 'h' port 9000 user 'u' password qwerty_05998_33 db 'db' table 't')) LAYOUT(FLAT()) LIFETIME(0)"
# A hidden value is a keyword or the name of a secret as well: `BY` after the name of a secret, a name that a value runs into.
run "CREATE USR u_05998 IDENTIFIED WITH sha256_password BY \"qwerty_05998_34\""
run "CREATE USR u_05998 IDENTIFIED WITH plaintext_password BY qwerty_05998_35"
run "CREATE NAMED COLLECTION c_05998 AS x = 1 OVERIDABLEY, password = a,secret_access_key = qwerty_05998_36"
# The secret that the AST does not have is the same as a value that it has: one occurrence of the value is shown.
run "BACKUP TABLE t_05998 TO File('collision_05998_37') SETTINGS base_backup = S3('http://h/b', 'id', 'collision_05998_37'), base_backup = DEFAULT x"
# The names of secrets with an underscore.
run "CREATE NAMED COLLECTION c_05998 AS x = 1 OVERIDABLEY, api_key = qwerty_05998_38, connection_string = qwerty_05998_38a"
# The secret that the AST does not have is the same as a keyword: a keyword is not a value, it does not show the secret.
run "backup TABLE t_05998 TO File('x') SETTINGS base_backup = S3('http://h/b', 'id', 'BACKUP'), base_backup = DEFAULT x"

# A query gets to the logs after the response to it is sent (https://github.com/ClickHouse/ClickHouse/issues/84364),
# so the logs are flushed until all the queries are there.
for _ in {1..120}; do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log, text_log"
    num_logged_queries=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count()
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday()
            AND type = 'ExceptionBeforeStart' AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}')")
    [ "$num_logged_queries" -ge "$n" ] && break
    sleep 0.5
done

echo "--- system.query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT query
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'ExceptionBeforeStart' AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}')
    ORDER BY query_id"

echo "--- leaks"
${CLICKHOUSE_CLIENT} --query "
    SELECT 'query_log', query, exception
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'ExceptionBeforeStart' AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}')
        AND (query LIKE '%qwerty%' OR exception LIKE '%qwerty%')
    ORDER BY query_id"
${CLICKHOUSE_CLIENT} --query "
    SELECT 'text_log', message
    FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= toDateTime(${test_start})
        AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}') AND message LIKE '%qwerty%'
    ORDER BY event_time_microseconds"
${CLICKHOUSE_CLIENT} --query "SELECT 'errors', last_error_message FROM system.errors WHERE last_error_message LIKE '%qwerty\_05998%'"
