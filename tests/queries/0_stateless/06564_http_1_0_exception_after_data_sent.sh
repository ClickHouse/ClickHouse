#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An HTTP/1.0 response has neither a length nor chunks. A query that fails after a part of its result was sent
# writes the exception at the end of the body, then the connection is closed.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0&max_threads=1&max_block_size=65536"

${CLICKHOUSE_CURL} -sS --http1.0 -D - "$URL" -d "SELECT number, throwIf(number = 1000000) FROM numbers(2000000)" \
    | tr -d '\r' | grep -a -i -o -E '^(HTTP/1\.0 .*|(connection|content-length|transfer-encoding):.*|__exception__)$|FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'
