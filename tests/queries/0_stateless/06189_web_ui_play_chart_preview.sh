#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With real-time previews (the `query_result_previews` setting) the Web UI redraws the chart of a
# query with `FORMAT Chart` while the query runs: every `preview` packet is a complete chart of the
# intermediate result (see `06188_query_result_previews_chart_format`), shown muted in place of the
# result until the result replaces it. A preview that stays on the screen as if it were the result
# is a silent failure, so the places that take it off are checked on the served page itself.

PLAY_PAGE=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/play")

UNINDENTED_PAGE=$(echo "$PLAY_PAGE" | sed -e 's/^[[:space:]]*//')

echo '--- only the previews of the Chart format are shown in place of a verbatim output'
echo "$UNINDENTED_PAGE" | grep -A 4 -F -m1 'if (options.onBytes || options.rawText)' | grep -c -x -F "if (options.onChartPreview && formatIs(options.format, 'Chart'))"

echo '--- a live stream shows them'
echo "$UNINDENTED_PAGE" | grep -c -x -F 'onChartPreview: verbatim ? (bytes) => verbatim.onChartPreview(bytes) : undefined,'

echo '--- a preview that comes after the first packet of the result is dropped'
echo "$UNINDENTED_PAGE" | grep -A 3 -x -F -m1 'onChartPreview(bytes)' | grep -c -x -F 'if (mode === null) targetResultEl.updateChartPreview(bytes, image_mime);'

echo '--- every preview replaces the previous one'
echo "$UNINDENTED_PAGE" | grep -A 3 -x -F -m1 'updateChartPreview(bytes, mime)' | grep -c -x -F 'this._clearChartPreview();'

echo '--- the picture of the result takes the mark of a preview off'
echo "$UNINDENTED_PAGE" | grep -A 3 -x -F -m1 'renderImage(bytes, mime)' | grep -c -x -F 'this._clearImage();'
echo "$UNINDENTED_PAGE" | grep -A 14 -x -F -m1 '_clearImage()' | grep -c -x -F -e "this._image.classList.remove('preview');" -e "this._vectorImage.classList.remove('preview');"

echo '--- the text of the result replaces the text of a preview'
echo "$UNINDENTED_PAGE" | grep -A 4 -x -F -m1 'updateRaw(data)' | grep -c -x -F 'this._clearChartPreview();'

echo '--- an error and an empty preview take the preview off'
echo "$UNINDENTED_PAGE" | grep -A 4 -x -F -m1 'clearPreview()' | grep -c -x -F 'this._clearChartPreview();'

# The run of a stopped query bails out on its stale run token before any cleanup of its own, so
# the Stop button itself takes the previews of the stopped cell off, of a table and of a chart alike.
echo '--- a stopped query takes the preview off'
echo "$UNINDENTED_PAGE" | grep -A 24 -x -F -m1 'function cancelTabRun(tab)' | grep -c -x -F "for (const el of cell.resultSlot.querySelectorAll('query-result')) el.clearPreview();"

echo '--- a stream that ends without a result takes the preview off'
echo "$UNINDENTED_PAGE" | grep -A 4 -x -F -m1 'finish(truncated)' | grep -c -x -F 'if (mode === null) targetResultEl.clearPreview();'

echo '--- the next query does not inherit the mark of a preview'
echo "$UNINDENTED_PAGE" | grep -A 1 -x -F "this._dataTable.classList.remove('preview');" | grep -c -x -F "this._dataUnparsed.classList.remove('preview');"
