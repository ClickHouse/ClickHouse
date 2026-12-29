#!/usr/bin/env bash
# Each element of a setting of type `Map` must be a pair of strings. The SQL parser reads only such pairs, so a view stored
# with another element could not be loaded again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The JSON queries are sent over HTTP: with `--allow_merge_tree_settings` (randomized `MergeTree` settings),
# `clickhouse-client` formats a `CREATE` query as SQL.
URL="${CLICKHOUSE_URL}&enable_json_ast_dialect=1&dialect=clickhouse_json"
KEY='{"field_type":"String","value":"a"}'
VALUE='{"field_type":"String","value":"b"}'
NUMBER='{"field_type":"UInt64","value":1}'
MESSAGE='Each element of a map setting must be a pair of strings'
CREATE="CREATE VIEW v AS SELECT 1 AS x SETTINGS additional_table_filters = {'a':'b'}"
SET="SET additional_table_filters = {'a':'b'}"

# Sends the query as a JSON AST with the items of the pair 'a':'b' replaced.
function run()
{
    local json
    json=$(${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" --data-binary "SELECT parseQueryToJSON(\$\$$1\$\$) FORMAT TSVRaw")
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary "${json/"$KEY,$VALUE"/"$2"}" 2>&1 | grep -o -m1 "$MESSAGE"
}

for query in "$CREATE" "$SET"
do
    echo "${query%% *}"
    run "$query" "$KEY,$NUMBER"
    run "$query" "$NUMBER,$VALUE"
    run "$query" "$KEY"
    run "$query" "$KEY,$VALUE,$VALUE"
done

echo 'Query parameter'
${CLICKHOUSE_CLIENT} --param_p "{'a':1}" -q "SET additional_table_filters = {p:Map(String, UInt64)}" 2>&1 | grep -o -m1 "$MESSAGE"

echo 'View'
${CLICKHOUSE_CLIENT} -q "EXISTS VIEW v"
run "$CREATE" "$KEY,$VALUE"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM v"
${CLICKHOUSE_CLIENT} -q "DROP VIEW IF EXISTS v SYNC"
