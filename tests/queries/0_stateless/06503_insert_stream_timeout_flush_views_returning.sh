#!/usr/bin/env bash
# Tags: no-async-insert
# no-async-insert: the test expects the rows received before the idle gap to be inserted while the request is still open.

# With `input_format_max_block_wait_ms`, the rows received so far must reach every table of a streaming insert while the
# client is silent: also the tables of dependent materialized views, and the table itself with `RETURNING`.
# Every insert here runs in one pipeline thread, so nothing can write the rows while this thread waits for the client.

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="async_insert=0&min_insert_block_size_rows=0&min_insert_block_size_bytes=0&input_format_parallel_parsing=0"
SETTINGS="${SETTINGS}&input_format_connection_handling=1&input_format_max_block_wait_ms=500&parallel_view_processing=0"

# $1: the numbers to send as one chunk of the request body
send_chunk()
{
    printf '%x\r\n%s\n\r\n' "$((${#1} + 1))" "$1" >&"${FD}"
}

# $1: name of the case, $2: additional settings, $3: query, the rest: tables that must get the rows
run_case()
{
    local name=$1 settings=$2 query=$3
    shift 3

    local count_query="SELECT '${name}'" expected=$name table
    for table in "$@"; do
        count_query="${count_query}, (SELECT count() FROM ${table})"
        expected="${expected}"$'\t100'
    done

    exec {FD}<>/dev/tcp/"${CLICKHOUSE_HOST}"/"${CLICKHOUSE_PORT_HTTP}"
    printf 'POST /?%s&%s%s&query=%s HTTP/1.1\r\nHost: %s\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n' \
        "${CLICKHOUSE_URL_PARAMS}" "${SETTINGS}" "${settings}" "${query// /%20}" "${CLICKHOUSE_HOST}" >&"${FD}"

    send_chunk "$(seq 100)"

    # The server gives up waiting for the client after `http_receive_timeout` (60 seconds in CI) and then writes the rows
    # in any case, so the deadline has to be shorter.
    local deadline=$((SECONDS + 45)) counts=""
    while (( SECONDS < deadline )); do
        counts=$(${CLICKHOUSE_CLIENT} --query "${count_query}")
        if [[ "$counts" == "$expected" ]]; then
            break
        fi
        sleep 0.25
    done
    echo "client is silent: ${counts}"

    send_chunk "$(seq 101 104)"
    printf '0\r\n\r\n' >&"${FD}"

    local response
    response=$(timeout 60 cat <&"${FD}" | tr -d '\r')
    exec {FD}>&-
    echo "request is complete: $(head -n 1 <<< "$response"), $(${CLICKHOUSE_CLIENT} --query "${count_query}")"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst1 (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst2 (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst1_child (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW mv1 TO dst1 AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv2 TO dst2 AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv1_child TO dst1_child AS SELECT x FROM dst1;

    CREATE TABLE plain (x UInt64) ENGINE = MergeTree ORDER BY x;"

run_case views "" "INSERT INTO src FORMAT TSV" src dst1 dst2 dst1_child

run_case returning "&max_threads=1&max_insert_threads=1" "INSERT INTO plain RETURNING (SELECT count()) FORMAT TSV" plain

${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE src; TRUNCATE TABLE dst1; TRUNCATE TABLE dst2; TRUNCATE TABLE dst1_child;"
run_case returning_and_views "" "INSERT INTO src RETURNING (SELECT count()) FORMAT TSV" src dst1 dst2 dst1_child

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE mv1_child, mv1, mv2;
    DROP TABLE src, dst1, dst2, dst1_child, plain;"
