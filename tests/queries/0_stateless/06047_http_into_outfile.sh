#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Over HTTP, the result of a query with INTO OUTFILE is sent as that file: an attachment with the
# file name, the format and the compression inferred from the name, never framed.

HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_headers"
BODY="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_body"
trap 'rm -f "$HEADERS" "$BODY"' EXIT

# run <URL parameters> <query> [<decompressor>] [<curl options>...]
run()
{
    local params=$1 query=$2 decompressor=${3:-cat}
    ${CLICKHOUSE_CURL} -sS -D "$HEADERS" -o "$BODY" "${CLICKHOUSE_URL}${params}" --data-binary "$query" "${@:4}"
    tr -d '\r' < "$HEADERS" \
        | grep -iE '^(HTTP/|Content-Type:|Content-Disposition:|X-ClickHouse-Format:|X-Injected)' \
        | sed -E 's#^HTTP/[0-9.]+ #HTTP #' | sed "s/${CLICKHOUSE_DATABASE}/DB/g" | LC_ALL=C sort
    $decompressor < "$BODY"
}

echo "--- format from the extension"
run '' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv'"

echo "--- only the base name, no file on the server"
OUT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_x.tsv"
run '' "SELECT 1, 'a' INTO OUTFILE '${OUT_FILE}'"
[ -e "${OUT_FILE}" ] && echo 'the server wrote the file' || echo 'no file on the server'

echo "--- compression from the extension"
run '' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv.gz'" 'gzip -dc'

echo "--- COMPRESSION and LEVEL"
run '' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv' COMPRESSION 'gzip' LEVEL 1" 'gzip -dc'

echo "--- TRUNCATE, APPEND, AND STDOUT"
for clause in TRUNCATE APPEND 'AND STDOUT'; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SELECT 1, 2 INTO OUTFILE 'a.tsv' ${clause}"
done

echo "--- invalid LEVEL"
for level in 1.5 100; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SELECT 1 INTO OUTFILE 'n.csv' COMPRESSION 'gzip' LEVEL ${level}" | grep -o -m1 'BAD_ARGUMENTS'
done

echo "--- FORMAT clause"
run '' "SELECT 1 AS x INTO OUTFILE 'x.csv' FORMAT JSONEachRow"

echo "--- X-ClickHouse-Format header"
run '' "SELECT 1 AS x INTO OUTFILE 'x.csv'" '' -H 'X-ClickHouse-Format: TSV'

echo "--- no extension, default_format"
run '&default_format=CSV' "SELECT 1, 'a' INTO OUTFILE 'noext'"

echo "--- no extension"
run '' "SELECT 1, 'a' INTO OUTFILE 'noext'"

echo "--- framing requested in the URL"
run '&framing_output_format=EventStream&send_logs_level=trace' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv'"

echo "--- framing requested in the query"
run '' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv' SETTINGS framing_output_format = 'JSONEachPacketString'"

echo "--- control characters and quotes in the file name"
run '' "SELECT 1 INTO OUTFILE 'a\\r\\nX-Injected: 1\".csv'"

echo "--- compression setting"
run '&compression=gzip' "SELECT number FROM numbers(3) INTO OUTFILE 'x.csv'" 'gzip -dc'

echo "--- a failed query leaves no complete compressed file"
${CLICKHOUSE_CURL} -sS -o "$BODY" "${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0" \
    --data-binary "SELECT number, throwIf(number = 800000) FROM numbers(1000000) INTO OUTFILE 'f.tsv.gz' SETTINGS max_threads = 1" 2>/dev/null
gzip -t < "$BODY" 2>/dev/null; echo "gzip -t exit code: $?"

echo "--- the Web UI request"
PLAY_PARAMS='&add_http_cors_header=1&enable_http_compression=1&use_query_cache=1&enable_reads_from_query_cache=0&enable_writes_to_query_cache=1&query_cache_ttl=600&query_cache_nondeterministic_function_handling=save&query_cache_system_table_handling=ignore&framing_output_format=None'
run "${PLAY_PARAMS}" "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv'" '' -H 'Origin: http://example.com'
tr -d '\r' < "$HEADERS" | grep -i '^Access-Control-Expose-Headers:' | grep -c 'Content-Disposition'

echo "--- the framed Web UI request"
run '&default_format=JSONCompactStringsEachRowWithNamesAndTypes&framing_output_format=EventStream&send_logs_level=trace' "SELECT number FROM numbers(3) INTO OUTFILE 'n.csv'"

echo "--- EXPLAIN AST: the explained statement owns the clause"
run '' "EXPLAIN AST SELECT 1 INTO OUTFILE 'inner.csv'" true
run '' "EXPLAIN SELECT 1 INTO OUTFILE 'outer.csv'" true

# The file never carries the exception, even if the query asks for it: the transfer breaks after the marker.
echo "--- a file that fails after the first rows"
for file in f.jsonl f.json; do
    ${CLICKHOUSE_CURL} -sS -o "$BODY" "${CLICKHOUSE_URL}${PLAY_PARAMS}&http_wait_end_of_query=0&http_response_buffer_size=0" \
        --data-binary "SELECT number, throwIf(number = 80000) FROM numbers(100000) INTO OUTFILE '${file}' SETTINGS max_threads = 1, max_block_size = 1000, output_format_parallel_formatting = 0, http_write_exception_in_output_format = 1" 2>/dev/null
    echo "${file}: curl exit code $?, last line $(tail -n 1 "$BODY" | tr -d '\r')"
done

echo "--- a query that fails before the first byte returns the error as text, not as the file"
run '' "SELECT throwIf(1) INTO OUTFILE 'e.csv'" 'grep -o -m1 FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'
echo "--- the error compressed as the file stays the file"
run '&compression=gzip' "SELECT throwIf(1) INTO OUTFILE 'e.csv'" true
gzip -dc < "$BODY" | grep -o -m1 FUNCTION_THROW_IF_VALUE_IS_NON_ZERO

echo "--- the Web UI hands the file to the browser as a download"
page="$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/play")"
[ "$(echo "$page" | grep -c -F 'await detectIntoOutfile(query)')" -ge 2 ] && echo 'INTO OUTFILE is detected on run and on download: OK'
echo "$page" | grep -q -F 'return postIntoOutfile(' && echo 'the query is run as a download: OK'
echo "$page" | grep -q -F 'submitDownload(url, query, text =>' && echo 'a response that is not the file is shown: OK'
echo "$page" | grep -q -F 'submitDownload(url, downloadQuery,' && echo 'the Download button submits the same way: OK'
echo "$page" | grep -q -F 'if (had_error || download_started) break;' && echo 'Run all stops after a query with INTO OUTFILE: OK'
