#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The generic filter dispatch of the logsql dialect decides, for the token that starts a filter,
# whether it is an operator filter, a stream filter, one of the reserved field names followed by
# ':', or just a plain word filter. Each query below contrasts one of those decisions with its
# neighbour, so the row count shows which branch was taken.
# Expected behaviour: the filter reference of VictoriaLogs LogsQL
# (https://docs.victoriametrics.com/victorialogs/logsql/#filters), the language this dialect
# implements (docs/guides/clickhouse/logsql.mdx, src/Parsers/LogsQL/LogsQLParser.h), which rejects
# unsupported syntax with NOT_IMPLEMENTED.
# Every query goes over HTTP, where one request carries exactly one statement, so a query that
# stops right after `and` really ends there; over the client a ';' would follow it instead, and the
# missing filter would be reported as a token that is not separated from `and`.

$CLICKHOUSE_CLIENT -q "CREATE TABLE logs_06593 (\`_time\` DateTime, \`_msg\` String, \`_stream\` String, \`_stream_id\` String, \`a\` String, \`b\` String) ENGINE = MergeTree ORDER BY _time"
$CLICKHOUSE_CLIENT -q "INSERT INTO logs_06593 VALUES ('2024-01-01 00:00:00', 'glint in _time handler', 'app', 'aa', 'alpha', 'beta'), ('2024-01-01 00:00:01', 'warn _stream setup', 'web', 'bb', 'delta', 'gamma'), ('2024-01-01 00:00:02', 'glint', 'app', 'cc', 'alpha', 'alpha'), ('2024-01-01 00:00:03', 'notice _stream_id and value_type', 'db', 'dd', 'zeta', 'eta')"

LOGSQL_URL="${CLICKHOUSE_URL}&dialect=logsql&enable_logsql_dialect=1&logsql_table=logs_06593"

# `=` compares the whole field value, `!=` is its negation: 1 and 3 of the 4 rows.
echo -n 'equals: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:=glint | count()'
echo -n 'not equals: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:!=glint | count()'

# `~` matches a regexp against the whole value, `!~` negates the same match.
echo -n 'regexp: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:~"^glint$" | count()'
echo -n 'negated regexp: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:!~"^glint$" | count()'

# A bare word is a word filter and matches the word inside a longer message too, while `exact()`
# is whole-value equality and `re()` is a regexp that is not anchored by itself.
echo -n 'word: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:glint | count()'
echo -n 'exact: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:exact(glint) | count()'
echo -n 're: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_msg:re("^glint") | count()'

# `le_field`/`lt_field` compare two fields of the same row, so the row that holds `alpha` in both
# fields is matched by `<=` and not by `<`.
echo -n 'le_field: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'a:le_field(b) | count()'
echo -n 'lt_field: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'a:lt_field(b) | count()'

# The reserved field names name a field only when a ':' follows. On their own they are ordinary
# words and are searched in the message field, which carries each of them in one row only; the
# `_stream` column itself holds none of them, and holds `app` in two rows.
echo -n '_time as a word: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_time | count()'
echo -n '_stream as a word: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_stream | count()'
echo -n '_stream_id as a word: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_stream_id | count()'
echo -n '_stream as a field: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary '_stream:exact(app) | count()'

# `value_type` is a word filter on its own as well, and a rejected filter when '(' follows it
# directly, because that filter reads the internal storage format of VictoriaLogs.
echo -n 'value_type as a word: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'value_type | count()'
echo -n 'value_type as a filter: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'value_type(foo) | count()' |& grep -om1 NOT_IMPLEMENTED

# A stream filter belongs to `_stream` and cannot be attached to an ordinary field, and `and` at
# the end of a query has no filter after it.
echo -n 'stream filter on a field: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'a:{env="prod"} | count()' |& grep -om1 SYNTAX_ERROR
echo -n 'trailing and: '
${CLICKHOUSE_CURL} -sS "$LOGSQL_URL" --data-binary 'a:alpha and' |& grep -om1 SYNTAX_ERROR

$CLICKHOUSE_CLIENT -q "DROP TABLE logs_06593"
