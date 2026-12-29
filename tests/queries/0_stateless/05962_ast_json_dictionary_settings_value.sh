#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The value of a dictionary setting is read by the SQL parser as a literal or as a map from strings to
# strings. A JSON AST (`dialect = 'clickhouse_json'`) can carry a value of another kind: an array, a tuple,
# or a map with a key or a value that is not a string. Such a value has no form that the parser reads, so
# the dictionary was created and its stored definition could not be parsed again: `ATTACH` failed with
# `SYNTAX_ERROR`, and so did the next start of the server.
#
# `CREATE DICTIONARY` rejects such a value. It does that when the query is executed and not when the JSON
# is read, because a query that fails while it is read is logged as it was sent, and the password of the
# source of the dictionary would be in the log.

CLICKHOUSE_CLIENT_JSON="${CLICKHOUSE_CLIENT} --enable_json_ast_dialect 1 --dialect clickhouse_json --log_comment 05962_${CLICKHOUSE_DATABASE}"

echo "--- the values that the parser reads go through a JSON AST"
${CLICKHOUSE_CLIENT} <<'SQL'
WITH formatQueryFromJSON(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2, s = 'str', f = 1.5, n = NULL, b = true, i = -1, e = {})$$)) AS f
SELECT f, formatQuerySingleLine(f) = formatQuerySingleLine(formatQuerySingleLine(f)) FORMAT TSVRaw;
SQL

# Sends the definition below as a JSON AST in which the first argument is replaced with the second one,
# and prints the reason of the rejection.
function try_create()
{
    local json
    json=$(${CLICKHOUSE_CLIENT} --query "
        SELECT replace(parseQueryToJSON(\$\$CREATE DICTIONARY d_05962 (k UInt64, v String) PRIMARY KEY k
            SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' PASSWORD 'SEKRIT_05962' TABLE 'nonexistent'))
            LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)\$\$), '$1', '$2') FORMAT TSVRaw")
    ${CLICKHOUSE_CLIENT_JSON} --query "$json" 2>&1 | grep -o -m1 'The value of the setting .* strings'
}

echo "--- a value of a map that is not a string"
try_create '{"field_type":"String","value":"b"}' '{"field_type":"UInt64","value":1}'

echo "--- a key of a map that is not a string"
try_create '{"field_type":"String","value":"a"}' '{"field_type":"UInt64","value":1}'

echo "--- an element of a map that is not a pair"
try_create '{"field_type":"String","value":"a"},' ''

echo "--- a map as the value of a map"
try_create '{"field_type":"String","value":"b"}' '{"field_type":"Map","value":[]}'

echo "--- an array"
try_create '{"field_type":"UInt64","value":2}' '{"field_type":"Array","value":[{"field_type":"UInt64","value":1}]}'

echo "--- a tuple"
try_create '{"field_type":"UInt64","value":2}' '{"field_type":"Tuple","value":[{"field_type":"String","value":"a"},{"field_type":"String","value":"b"}]}'

echo "--- a number with a comment after it, which would hide the closing bracket of the settings"
try_create '{"field_type":"UInt64","value":2}' '{"field_type":"Number","value":"Number_2--"}'

${CLICKHOUSE_CLIENT} --query "
SELECT '--- nothing is created';
SELECT count() FROM system.tables WHERE database = currentDatabase();

SELECT '--- the rejected queries are logged, and without the password of the source';
SYSTEM FLUSH LOGS query_log;
SELECT count() > 0, countIf(query LIKE '%SEKRIT_05962%')
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05962_${CLICKHOUSE_DATABASE}' AND event_date >= yesterday();
"
