#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# https://github.com/ClickHouse/ClickHouse/issues/138754
# The omitted fields are filled where the data is parsed: in the server for HTTP, in the client for the native protocol.

file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.jsonl"
insert='INSERT INTO t_nested_omitted FORMAT JSONEachRow'
row='{"k": 1}'

function show()
{
    echo "$1"
    ${CLICKHOUSE_CLIENT} -q "SELECT k, n.a, n.b FROM t_nested_omitted; TRUNCATE TABLE t_nested_omitted"
}

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_nested_omitted (k UInt8, \`n.a\` Array(UInt8) DEFAULT [1, 2], \`n.b\` Array(UInt8)) ENGINE = Memory;
    CREATE TABLE t_nested_independent (k UInt8, \`n.a\` Array(UInt8) DEFAULT [1, 2], \`n.b\` Array(UInt8))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
    CREATE TABLE t_nested_settings (k UInt8, \`n.a\` Array(UInt8) DEFAULT [1, 2], \`n.b\` Array(UInt8),
        p UInt8 DEFAULT toUInt8(getSetting('enable_parallel_replicas'))) ENGINE = Memory;
"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$insert $row"
show "HTTP, data in the query"

echo "$row" | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=${insert// /+}" --data-binary @-
show "HTTP, data in the body"

# With parallel replicas a synchronous insert runs with a copy of the query context, where they are off. The defaults use the copy.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=0&enable_parallel_replicas=1&max_parallel_replicas=3&parallel_replicas_mode=read_tasks&automatic_parallel_replicas_mode=0" \
    --data-binary "INSERT INTO t_nested_settings FORMAT JSONEachRow $row"
echo "HTTP, parallel replicas"
${CLICKHOUSE_CLIENT} -q "SELECT k, n.a, n.b, p FROM t_nested_settings"

echo "$row" | ${CLICKHOUSE_CLIENT} -q "$insert"
show "client, stdin"

echo "$row" > "$file"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_nested_omitted FROM INFILE '$file' FORMAT JSONEachRow"
show "client, INFILE"

${CLICKHOUSE_CLIENT} -q "INSERT INTO t_nested_omitted (k, n.a, n.b) FROM INFILE '$file' FORMAT JSONEachRow"
show "client, INFILE with a column list"

echo "$row" | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=INSERT+INTO+t_nested_independent+FORMAT+JSONEachRow" --data-binary @-
echo "independent members"
${CLICKHOUSE_CLIENT} -q "SELECT k, n.a, n.b FROM t_nested_independent; DROP TABLE t_nested_omitted, t_nested_independent, t_nested_settings"

# The columns of the destination are the structure hint for file() in the RETURNING query.
echo '{"k": 1, "x": [7]}' > "$file"
echo "local, structure hint in RETURNING"
${CLICKHOUSE_LOCAL} -q "
    CREATE TABLE t_nested_omitted (k UInt8, \`n.a\` Array(UInt8) DEFAULT [], \`n.b\` Array(UInt8)) ENGINE = Memory;
    INSERT INTO t_nested_omitted RETURNING (SELECT k, x, y FROM file('$file')) FORMAT JSONEachRow {\"k\": 1, \"n.a\": [1], \"n.b\": [1]}
" < /dev/null

rm -f "$file"
