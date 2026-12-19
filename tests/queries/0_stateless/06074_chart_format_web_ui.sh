#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The Web UI (`programs/server/play.html`) shows the picture of the `Chart` format. It sends every
# query with the `EventStream` framing format, and the `Content-Type` of such a response is the one of
# the framing. So the server tells the content type of the output format in the
# `X-ClickHouse-Format-Content-Type` header, and the page shows a picture or a text by it:
# `chart_output = 'unicode'` stays a text. The page also asks for a picture as wide as the result.
#
# This test pins that contract between the served page and the server.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&output_format_parallel_formatting=0"
PLAY_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/play"

result_file="${CLICKHOUSE_TMP}/chart_web_ui_$$.sse"
header_file="${CLICKHOUSE_TMP}/chart_web_ui_headers_$$.txt"

QUERY="SELECT number AS x, number * number AS y FROM numbers(10) FORMAT Chart"

# Prints the headers that tell what the response is.
request()
{
    ${CLICKHOUSE_CURL} -sS -o "$result_file" -D "$header_file" "$@"
    for name in 'Content-Type' 'X-ClickHouse-Format' 'X-ClickHouse-Format-Content-Type'
    do
        value=$(tr -d '\r' < "$header_file" | grep -i "^${name}: " | cut -d' ' -f2-)
        echo "${name}: ${value:-none}"
    done
}

# The beginning of the output of the format: the decoded payloads of the `data` packets.
payload_head()
{
    awk 'BEGIN { RS = ""; FS = "\n" } $1 == "event: data" { for (i = 2; i <= NF; i++) if ($i ~ /^data:/) print substr($i, 7) }' "$result_file" \
        | while read -r payload; do printf '%s' "$payload" | base64 -d; done | head -c "$1"
    echo
}

echo '--- a framed picture: the content type of the format is in its own header'
request "${URL}&framing_output_format=EventStream" -d "$QUERY"
payload_head 4

echo '--- a framed text of the same format'
request "${URL}&framing_output_format=EventStream" -d "$QUERY SETTINGS chart_output = 'unicode'"

echo '--- a framed response of another format'
request "${URL}&framing_output_format=EventStream" -d "SELECT 1 FORMAT JSONEachRow"

echo '--- without framing the content type of the response is the one of the format'
request "${URL}" -d "$QUERY"

echo '--- a query without a result has no output format'
request "${URL}&framing_output_format=EventStream" -d "SET max_threads = 1"

echo '--- a script of another origin can read the header'
tr -d '\r' < "$header_file" | grep -i '^Access-Control-Expose-Headers: ' | grep -o -F 'X-ClickHouse-Format-Content-Type'

page="$(${CLICKHOUSE_CURL} -sS "${PLAY_URL}")"

echo '--- the page takes the type of the picture from this header'
echo "$page" | grep -o -F "imageMimeOfResponse(format, response.headers.get('X-ClickHouse-Format-Content-Type'))" | head -n1
echo "$page" | grep -o -F "return type.startsWith('image/') ? type : imageMimeForFormat(format);" | head -n1

echo '--- the saved result keeps the type, because the saved stream does not have it, and the replay takes it from there'
[ "$(echo "$page" | grep -c -F 'image_mime: result.image_mime ?? null,')" -eq 2 ] && echo 'both single-query saves persist it: OK'
echo "$page" | grep -q -F 'image_mime: r ? (r.image_mime ?? null) : null,' && echo 'the multi-statement save persists it: OK'
echo "$page" | grep -q -F 'image_mime: stateData.image_mime ?? null,' && echo 'the tab snapshot round-trips it: OK'
[ "$(echo "$page" | grep -c -E 'renderEventStreamText\(.*\.truncated, (snap|result)\.image_mime\);')" -eq 2 ] && echo 'both restore sites replay it: OK'

echo '--- a vector picture keeps the size it is drawn for and its proportions: it is only made smaller, with the window'
echo "$page" | grep -o -F "const is_vector = mime.startsWith('image/svg+xml');" | head -n1
echo "$page" | grep -o -F "this._image.classList.toggle('vector', is_vector);" | head -n1
echo "$page" | grep -A4 -E '^ *#image$' | grep -oE 'max-width: 100%;$'
echo "$page" | grep -A4 -E '^ *#image\.vector$' | grep -oE '(width: [^;]*|height: auto);$'

echo '--- the page asks for the width of the result when the query names the format'
echo "$page" | grep -o -F "const is_chart_format = explicit_format && explicit_format.toLowerCase() === 'chart';" | head -n1
echo "$page" | grep -o -F "url += '&chart_image_width=' + width;" | head -n1
echo "--- and draws the picture again for a new width of the result, reading the result from the query cache"
echo "$page" | grep -o -F "let picture_url = url + '&use_query_cache=1&enable_reads_from_query_cache=1&enable_writes_to_query_cache=0" | head -n1
echo "$page" | grep -o -F "this._pictureResizeTimer = setTimeout(() => this.redrawPicture(), 200);" | head -n1

echo '--- and the server accepts the least and the greatest width that the page can ask for'
limits="$(echo "$page" | sed -n 's/^ *return Math\.min(\([0-9]*\), Math\.max(\([0-9]*\), Math\.round(width)));$/\2 \1/p')"
for width in $limits
do
    ${CLICKHOUSE_CURL} -sS -o "$result_file" "${URL}&framing_output_format=EventStream&chart_image_width=${width}" -d "$QUERY"
    payload_head 70 | grep -o -E '<svg [^>]* width="[0-9]+" height="[0-9]+"'
done

rm -f "$result_file" "$header_file"
