#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An HTTP response can be compressed in two independent ways, and each has its own level:
# - the transport-level compression (`Accept-Encoding` -> `Content-Encoding`): `http_zlib_compression_level`
#   for `gzip` and `deflate`, a fixed level for other methods;
# - the result written as a compressed file (the `compression` setting or a file extension in the URL path):
#   `output_format_compression_level` for every method, as with `INTO OUTFILE` or the `file` table function.

QUERY="SELECT+number+FROM+numbers(100000)"
FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_response"

# A setting is used if the size of the response depends on it, and ignored if it does not. The sizes are compared
# for inequality and not for order: a higher level does not have to give a smaller result on such data.

# The size of the response with the transport-level compression.
function transport_size()
{
    ${CLICKHOUSE_CURL} -sS -H "Accept-Encoding: $1" "${CLICKHOUSE_URL}&enable_http_compression=1&$2&query=${QUERY}" | wc -c
}

# The size of the response with the body written as a compressed file.
function file_size()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&compression=$1&$2&query=${QUERY}" | wc -c
}

function check()
{
    local description=$1 code=$2 path=$3
    echo -n "${description}: ${code} "
    ${CLICKHOUSE_LOCAL} -q "SELECT count(), sum(toUInt64(line)) FROM file('${path}', LineAsString)"
}

echo "--- transport"

# `output_format_compression_level` is not a level of the transport: 22 is a valid value of the setting,
# but not a valid level of `xz` (presets 0..9), and it must not reach the `xz` encoder.
code=$(${CLICKHOUSE_CURL} -sS -o "${FILE}.xz" -w '%{http_code}' -H "Accept-Encoding: xz" \
    "${CLICKHOUSE_URL}&enable_http_compression=1&output_format_compression_level=22&query=${QUERY}")
check "xz output_format_compression_level=22" "$code" "${FILE}.xz"

[[ $(transport_size gzip "http_zlib_compression_level=1") -ne $(transport_size gzip "http_zlib_compression_level=9") ]] && echo "gzip uses http_zlib_compression_level"
[[ $(transport_size gzip "output_format_compression_level=1") -eq $(transport_size gzip "output_format_compression_level=9") ]] && echo "gzip ignores output_format_compression_level"
[[ $(transport_size zstd "output_format_compression_level=1") -eq $(transport_size zstd "output_format_compression_level=19") ]] && echo "zstd ignores output_format_compression_level"
[[ $(transport_size lz4 "output_format_compression_level=1") -eq $(transport_size lz4 "output_format_compression_level=9") ]] && echo "lz4 ignores output_format_compression_level"

echo "--- file"

# No `Accept-Encoding` here: it is the body itself that is a compressed file.
code=$(${CLICKHOUSE_CURL} -sS -o "${FILE}.zst" -w '%{http_code}' \
    "${CLICKHOUSE_URL}&compression=zstd&output_format_compression_level=19&query=${QUERY}")
check "zstd output_format_compression_level=19" "$code" "${FILE}.zst"

code=$(${CLICKHOUSE_CURL} -sS -o "${FILE}.gz" -w '%{http_code}' \
    "${CLICKHOUSE_URL}&compression=gzip&output_format_compression_level=9&query=${QUERY}")
check "gzip output_format_compression_level=9" "$code" "${FILE}.gz"

[[ $(file_size zstd "output_format_compression_level=1") -ne $(file_size zstd "output_format_compression_level=19") ]] && echo "zstd uses output_format_compression_level"
[[ $(file_size zstd "http_zlib_compression_level=1") -eq $(file_size zstd "http_zlib_compression_level=9") ]] && echo "zstd ignores http_zlib_compression_level"
[[ $(file_size gzip "output_format_compression_level=1") -ne $(file_size gzip "output_format_compression_level=9") ]] && echo "gzip uses output_format_compression_level"
[[ $(file_size gzip "http_zlib_compression_level=1") -eq $(file_size gzip "http_zlib_compression_level=9") ]] && echo "gzip ignores http_zlib_compression_level"

rm -f "${FILE}".*
