#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the test speaks raw HTTP on a socket and builds a gzip body with python3.

# A streaming insert over a chunked HTTP request body (`input_format_max_block_wait_ms` together with
# `input_format_connection_handling`, documented in src/Core/FormatFactorySettings.h) makes the row input
# format ask its read buffer whether more data is ready before every row, so the readiness check of the
# chunked body has to deal with partial chunk framing. Documented behaviour: the wait only bounds how long
# a block may be held back, so the data that was sent must be inserted completely and unchanged.
# The two requests differ only in how the end of a chunk arrives:
#   plain: the two footer bytes of one chunk are split, and the footer of the next chunk is withheld;
#   gzip:  the gzip trailer finishes the stream, so the body is already at its end when the next check runs.
# Only the decoded rows and the HTTP status are asserted, never an intermediate flush, so no assertion
# here depends on timing.

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
GZ="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.gz"
HOST_PORT="${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
# The pause belongs to the input of the test: it keeps every piece of the chunk framing in its own write,
# and it is longer than the `input_format_max_block_wait_ms` of the first request.
GAP=0.3

trap 'rm -f "$GZ"' EXIT

# Every statement goes over HTTP, and the sink is a Memory table: the body of the request is what this
# test is about, so nothing else should spend time.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "CREATE TABLE ${TABLE} (line String) ENGINE = Memory"

PARAMS="${CLICKHOUSE_URL_PARAMS}&async_insert=0&min_insert_block_size_rows=0&min_insert_block_size_bytes=0"
PARAMS="${PARAMS}&input_format_connection_handling=1&input_format_parallel_parsing=0"
QUERY="query=INSERT%20INTO%20${TABLE}%20FORMAT%20LineAsString"

# $1: additional URL parameters, $2: additional request header lines
open_request()
{
    exec {FD}<>/dev/tcp/"${CLICKHOUSE_HOST}"/"${CLICKHOUSE_PORT_HTTP}"
    printf 'POST /?%s&%s&%s HTTP/1.1\r\nHost: %s\r\n%bTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n' \
        "$PARAMS" "$1" "$QUERY" "$HOST_PORT" "$2" >&${FD}
}

# $1: label of the request; prints its HTTP status and closes the socket
print_status()
{
    local line
    IFS= read -r -t 30 line <&${FD} || line="no response"
    exec {FD}>&-
    if [[ "$line" == HTTP/*" 200 "* ]]; then echo "$1: 200"; else echo "$1: $line"; fi
}

# Prints what the table holds now. `use_query_cache=0`: both checks read the same table with the same
# text, so a cached first result would hide the rows of the second request.
check() { ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary \
    "SELECT count(), arraySort(groupArray(line)) FROM ${TABLE} SETTINGS use_query_cache=0"; }

# The first chunk carries only the carriage return of its footer, so the readiness check finds one footer
# byte; the second chunk arrives without any footer, so the check finds none and has to wait for it.
open_request "input_format_max_block_wait_ms=50" ""
printf '4\r\na\nb\n\r' >&${FD}
sleep "$GAP"
printf '\n4\r\nc\nd\n' >&${FD}
sleep "$GAP"
printf '\r\n0\r\n\r\n' >&${FD}
print_status plain
check

# The gzip trailer ends the stream, so the decompressor reaches the last chunk of length 0 while it still
# returns the decoded rows; the readiness check then runs on a chunked body that is already finished.
python3 -c "import gzip,sys; sys.stdout.buffer.write(gzip.compress(b'e\nf\ng\n'))" > "$GZ"
open_request "input_format_max_block_wait_ms=500" 'Content-Encoding: gzip\r\n'
printf '%x\r\n' "$(wc -c < "$GZ")" >&${FD}
cat "$GZ" >&${FD}
printf '\r\n0\r\n\r\n' >&${FD}
print_status gzip
check
