#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A result without rows in the `Native` output format is one block with the names and types of the columns
# and no rows, so a client still learns the structure of the result (the native protocol sends such a block too).

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.native"
query="SELECT 1 AS x, 'a' AS s WHERE 0"

read_back()
{
    ${CLICKHOUSE_LOCAL} --input-format Native --query "DESCRIBE TABLE table SETTINGS describe_compact_output = 1" < "$out"
    ${CLICKHOUSE_LOCAL} --input-format Native --query "SELECT count() FROM table" < "$out"
}

echo "-- an empty result over HTTP"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "$query" > "$out"
wc -c < "$out"
read_back

echo "-- the setting disabled, or an older compatibility: no output, as before"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native&output_format_native_write_header_for_empty_result=0" --data-binary "$query" | wc -c
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native&compatibility=26.12" --data-binary "$query" | wc -c

echo "-- a result with rows is unchanged"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "SELECT 1 AS x, 'a' AS s" > "$out"
wc -c < "$out"
${CLICKHOUSE_LOCAL} --input-format Native --query "SELECT * FROM table" < "$out"

echo "-- WITH TOTALS over no rows: only the header"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" \
    --data-binary "SELECT number % 2 AS k, count() AS c FROM numbers(0) GROUP BY k WITH TOTALS" > "$out"
read_back

echo "-- an exception before any row: only the error"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "SELECT throwIf(number = 0) AS x FROM numbers(1)" | head -c 5
echo

echo "-- clickhouse-client"
${CLICKHOUSE_CLIENT} --query "$query FORMAT Native" > "$out"
read_back

echo "-- a Native file written without rows"
file="${CLICKHOUSE_DATABASE}_empty.native"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$file', 'Native', 'x UInt8, s String') SELECT 1, 'a' WHERE 0 SETTINGS engine_file_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "DESCRIBE file('$file') SETTINGS describe_compact_output = 1"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM file('$file')"

echo "-- some of the columns, in another order, from a Native file written without rows"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$file', 'Native', 'a UInt8, b String, c UInt16') SELECT 1, 'x', 2 WHERE 0 SETTINGS engine_file_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "SELECT count(), any(c), any(a) FROM file('$file')"
${CLICKHOUSE_CLIENT} --query "SELECT count(), any(d), any(c) FROM file('$file', 'Native', 'a UInt8, b String, c UInt16, d UInt8')"

echo "-- a File(Native) table with an empty INSERT between two others"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS native_empty_insert"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE native_empty_insert (a UInt8, b String, c UInt16) ENGINE = File(Native)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO native_empty_insert VALUES (1, 'x', 10)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO native_empty_insert SELECT 2, 'y', 20 WHERE 0"
${CLICKHOUSE_CLIENT} --query "INSERT INTO native_empty_insert VALUES (3, 'z', 30)"
${CLICKHOUSE_CLIENT} --query "SELECT c, a FROM native_empty_insert ORDER BY a"
${CLICKHOUSE_CLIENT} --query "SELECT b FROM native_empty_insert ORDER BY b"
${CLICKHOUSE_CLIENT} --query "DROP TABLE native_empty_insert"

echo "-- the input of an executable script for an empty input query: nothing, with or without send_chunk_header"
scripts_dir=$(mktemp -d "${CLICKHOUSE_TMP}/native_empty_scripts_XXXXXX")
cat > "${scripts_dir}/no_input.sh" << 'SCRIPT'
#!/usr/bin/env bash
# Fails if the process gets any input.
[ "$(wc -c)" -eq 0 ]
SCRIPT
chmod +x "${scripts_dir}/no_input.sh"
cat > "${scripts_dir}/config.xml" << EOF
<clickhouse>
    <user_scripts_path>${scripts_dir}/</user_scripts_path>
</clickhouse>
EOF
for send_chunk_header in 0 1; do
    ${CLICKHOUSE_LOCAL} --config-file="${scripts_dir}/config.xml" --query "
        SELECT count() FROM executable('no_input.sh', 'Native', 'n UInt64', (SELECT number FROM numbers(0)),
            SETTINGS send_chunk_header = ${send_chunk_header}, check_exit_code = 1)"
done
rm -rf "${scripts_dir}"

rm -f "$out"
