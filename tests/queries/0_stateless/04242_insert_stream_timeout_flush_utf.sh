#!/usr/bin/env bash
# Tags: no-async-insert
# no-async-insert: the test expects the rows received before the idle gap to be inserted while the request is still open.

# A streaming HTTP insert of `UTF-16LE` / `UTF-32LE` data with a BOM must flush the rows received so far after
# `input_format_max_block_wait_ms`, like it does for `UTF-8`. The first chunk ends in the middle of a code unit,
# so the converting buffer must not report it as readable and must not wait for the rest of it before returning
# the rows already converted. `TabSeparated` consumes the row delimiter, so after the last complete row
# only the partial code unit is buffered when the parser polls for more data.

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="test_insert_stream_timeout_utf"
TMP_PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
FIRST_BATCH_ROWS=100
SECOND_BATCH_ROWS=4

cleanup()
{
    jobs -pr | xargs -r kill 2>/dev/null || true
    rm -f "${TMP_PREFIX}"_*.data
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id UInt64, data String) ENGINE = MergeTree ORDER BY id"

run_case()
{
    local encoding=$1
    local first_batch="${TMP_PREFIX}_${encoding}_first.data"
    local second_batch="${TMP_PREFIX}_${encoding}_second.data"

    ${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

    # The first chunk is the BOM, the rows of the first batch and the first byte of the second batch.
    python3 -c '
import sys
encoding, first_path, second_path, first_rows, second_rows = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
bom = {"utf-16-le": b"\xff\xfe", "utf-32-le": b"\xff\xfe\x00\x00"}[encoding]
def rows(base, n):
    return "".join("%d\ta\U0001F600b\n" % (base + i) for i in range(1, n + 1)).encode(encoding)
first = bom + rows(100000, first_rows)
second = rows(200000, second_rows)
open(first_path, "wb").write(first + second[:1])
open(second_path, "wb").write(second[1:])
' "$encoding" "$first_batch" "$second_batch" "$FIRST_BATCH_ROWS" "$SECOND_BATCH_ROWS"

    local query="INSERT%20INTO%20${TABLE}%20FORMAT%20TabSeparated"
    local insert_url="${CLICKHOUSE_URL}&async_insert=0&min_insert_block_size_rows=0&min_insert_block_size_bytes=0&input_format_max_block_wait_ms=500&input_format_connection_handling=1&input_format_parallel_parsing=0&input_format_detect_utf_bom=1&query=${query}"
    local url_without_scheme="${insert_url#http://}"
    if [[ "$url_without_scheme" == "$insert_url" ]]; then
        echo "Only HTTP URLs are supported by this test"
        exit 1
    fi

    local host_port="${url_without_scheme%%/*}"
    local request_path="/${url_without_scheme#*/}"
    local host="${host_port%%:*}"
    local port=80
    if [[ "$host_port" == *:* ]]; then
        port="${host_port##*:}"
    fi

    local http_fd
    exec {http_fd}<>/dev/tcp/"$host"/"$port"
    printf 'POST %s HTTP/1.1\r\nHost: %s\r\nUser-Agent: clickhouse-test\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n' \
        "$request_path" "$host_port" >&${http_fd}

    send_chunk()
    {
        local chunk_file=$1
        local chunk_size
        chunk_size=$(wc -c < "$chunk_file")
        printf '%x\r\n' "$chunk_size" >&${http_fd}
        cat "$chunk_file" >&${http_fd}
        printf '\r\n' >&${http_fd}
    }

    send_chunk "$first_batch"

    # Poll for the partial flush. Use wall-clock time so that slow debug builds
    # under CI contention still see the timeout-based flush before giving up.
    local deadline=$(($(date +%s) + 120))
    local rows_before_close=0
    while (( $(date +%s) < deadline )); do
        rows_before_close=$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE}")
        if [[ "$rows_before_close" == "$FIRST_BATCH_ROWS" ]]; then
            break
        fi
        sleep 0.25
    done

    echo "${encoding}: rows before close: ${rows_before_close}"

    send_chunk "$second_batch"
    printf '0\r\n\r\n' >&${http_fd}

    local status_line
    if ! IFS= read -r -t 30 status_line <&${http_fd}; then
        echo "${encoding}: no HTTP response"
        exec {http_fd}>&-
        exit 1
    fi

    exec {http_fd}>&-

    if [[ "$status_line" != HTTP/*" 200 "* ]]; then
        echo "${encoding}: unexpected HTTP response: ${status_line}"
        exit 1
    fi

    echo "${encoding}: final rows: $(${CLICKHOUSE_CLIENT} --query "SELECT count(), countIf(data = 'a😀b'), min(id), max(id) FROM ${TABLE}")"
}

run_case utf-16-le
run_case utf-32-le
