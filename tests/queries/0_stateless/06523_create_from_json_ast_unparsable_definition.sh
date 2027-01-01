#!/usr/bin/env bash
# A JSON AST or a query parameter can have values that the SQL parser does not read. A definition is stored as SQL text, so
# with such a value the server did not start again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The JSON queries are sent over HTTP: with `--allow_merge_tree_settings` (randomized `MergeTree` settings),
# `clickhouse-client` formats a `CREATE` query as SQL.
URL="${CLICKHOUSE_URL}&enable_json_ast_dialect=1&dialect=clickhouse_json"
KEY='{"field_type":"String","value":"a"}'
VALUE='{"field_type":"String","value":"b"}'
NUMBER='{"field_type":"UInt64","value":7}'
COMMENT='{"field_type":"Number","value":"Number_7--"}'
ARRAY="{\"field_type\":\"Array\",\"value\":[$NUMBER]}"
MAP_ERROR='Each element of a map setting must be a pair of strings'
DEFINITION_ERROR='Syntax error (definition to store)'
CREATE="CREATE VIEW v AS SELECT 1 AS x SETTINGS additional_table_filters = {'a':'b'}"
SET="SET additional_table_filters = {'a':'b'}"
FUNCTION="f_${CLICKHOUSE_DATABASE}"
DATABASE="${CLICKHOUSE_DATABASE}_2"
PASSWORD="password_${CLICKHOUSE_DATABASE}"

# Sends the query $1 as a JSON AST with $2 replaced by $3, and then $4 by $5.
function run()
{
    local json
    json=$(${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" --data-binary "SELECT parseQueryToJSON(\$\$$1\$\$) FORMAT TSVRaw")
    json=${json/"$2"/"$3"}
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary "${json/"$4"/"$5"}" 2>&1 | grep -oF -e "$MAP_ERROR" -e "$DEFINITION_ERROR" -e "$PASSWORD"
}

# Sends the SQL query $1 with the URL-encoded value $2 of the query parameter `p`.
function run_sql()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_p=$2" --data-binary "$1" 2>&1 | grep -oF -e "$DEFINITION_ERROR" -e "$PASSWORD"
}

for query in "$CREATE" "$SET"
do
    echo "${query%% *}"
    run "$query" "$KEY,$VALUE" "$KEY,$NUMBER"
    run "$query" "$KEY,$VALUE" "$NUMBER,$VALUE"
    run "$query" "$KEY,$VALUE" "$KEY"
    run "$query" "$KEY,$VALUE" "$KEY,$VALUE,$VALUE"
done

echo 'Query parameter'
${CLICKHOUSE_CLIENT} --param_p "{'a':1}" -q "SET additional_table_filters = {p:Map(String, UInt64)}" 2>&1 | grep -o -m1 "$MAP_ERROR"

echo 'Settings that CREATE does not apply'
REMOTE="remote('127.0.0.1', 'system', 'one', 'default', '$PASSWORD')"
run "CREATE VIEW v (x UInt8) AS SELECT x FROM (SELECT 1 AS x SETTINGS additional_table_filters = {'a':'b'}), $REMOTE" "$VALUE" "$NUMBER"
run "CREATE VIEW v AS SELECT 1 AS x SETTINGS SQL_q = {'a':'b'}" "$VALUE" "$NUMBER"
run "CREATE VIEW v (x UInt8) AS SELECT x FROM (SELECT 1 AS x SETTINGS max_threads = 7)" "$NUMBER" "$ARRAY"
run "CREATE FUNCTION $FUNCTION AS (x) -> x IN (SELECT 1 FROM $REMOTE SETTINGS additional_table_filters = {'a':'b'})" "$VALUE" "$NUMBER"
run "CREATE FUNCTION $FUNCTION ON CLUSTER test_shard_localhost AS (x) -> x IN (SELECT 1 SETTINGS SQL_q = {'a':'b'})" "$VALUE" "$NUMBER"
run "CREATE DATABASE $DATABASE ENGINE = Atomic UNIQUE KEY 1 IN (SELECT 1 SETTINGS SQL_q = {'a':'b'})" "$VALUE" "$NUMBER"
# In one line, the comment would hide the wrong value.
run "CREATE VIEW v AS SELECT 1 AS x SETTINGS SQL_n = 7 UNION ALL SELECT 2 AS x SETTINGS SQL_q = {'a':'b'}" "$VALUE" "$NUMBER" "$NUMBER" "$COMMENT"

echo 'Query parameters in SQL'
MAP='%7B%27a%27:1%7D'
FILTERS='SETTINGS additional_table_filters = {p:Map(String, UInt64)}'
run_sql "CREATE DATABASE $DATABASE ENGINE = Atomic UNIQUE KEY 1 IN (SELECT 1 $FILTERS)" "$MAP"
run_sql "CREATE FUNCTION $FUNCTION AS (x) -> x IN (SELECT 1 FROM $REMOTE $FILTERS)" "$MAP"
run_sql "CREATE FUNCTION $FUNCTION ON CLUSTER test_shard_localhost AS (x) -> x IN (SELECT 1 SETTINGS max_threads = {p:Array(UInt8)})" "%5B7%5D"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() FROM system.tables WHERE database = currentDatabase();
    SELECT count() FROM system.functions WHERE name = '$FUNCTION';
    SELECT count() FROM system.databases WHERE name = '$DATABASE'"
# An entry of the query log can be written after the HTTP response.
for _ in {1..60}
do
    LOG=$(${CLICKHOUSE_CLIENT} -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT count(), countIf(concat(query, formatted_query, exception) LIKE '%$PASSWORD%') FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND exception LIKE '%$DEFINITION_ERROR%'")
    [[ "$LOG" == 10$'\t'* ]] && break
    sleep 0.5
done
echo "$LOG"

echo 'Valid definitions'
run "$CREATE"
run "CREATE FUNCTION $FUNCTION AS (x) -> x IN (SELECT 1 SETTINGS additional_table_filters = {'a':'b'})"
${CLICKHOUSE_CLIENT} -q "SELECT x, $FUNCTION(x) FROM v; DROP FUNCTION $FUNCTION"
run_sql "CREATE FUNCTION $FUNCTION AS (x) -> x IN (SELECT 1 SETTINGS max_threads = {p:UInt8})" 7
${CLICKHOUSE_CLIENT} -q "SELECT $FUNCTION(1)"
# A short `ATTACH` takes the definition from the disk. For a dictionary, it has no SQL form as an `ATTACH` query.
${CLICKHOUSE_CLIENT} -q "
    CREATE DICTIONARY d (k UInt64, a UInt8) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    DETACH DICTIONARY d"
run "ATTACH DICTIONARY d"
${CLICKHOUSE_CLIENT} -q "EXISTS DICTIONARY d"
${CLICKHOUSE_CLIENT} -q "DROP DICTIONARY IF EXISTS d; DROP VIEW IF EXISTS v SYNC; DROP FUNCTION IF EXISTS $FUNCTION; DROP DATABASE IF EXISTS $DATABASE"
