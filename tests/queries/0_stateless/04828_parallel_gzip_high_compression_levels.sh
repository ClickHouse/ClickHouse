#!/usr/bin/env bash
# Tags: no-fasttest
# Enabling `max_generic_compression_threads` must not reject gzip compression levels that are valid
# for the serial writer. gzip accepts levels up to 12, but the parallel deflater has the levels of zlib,
# only up to 9: levels above 9 must transparently stay on the serial writer instead of failing,
# for both `INTO OUTFILE ... LEVEL` and `http_zlib_compression_level`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -o pipefail

if ! command -v gzip &> /dev/null; then echo "gzip not found" 1>&2; exit 1; fi

max_level=12

query="SELECT number, toString(number % 100) FROM numbers(100000)"
reference=$(${CLICKHOUSE_LOCAL} -q "$query FORMAT TSV" | md5sum)

function check_outfile_level()
{
    local level=$1
    local file="${CLICKHOUSE_TMP}/04828_level_test.tsv.gz"
    rm -f "$file"
    ${CLICKHOUSE_CLIENT} -q "$query INTO OUTFILE '$file' TRUNCATE COMPRESSION 'gzip' LEVEL $level FORMAT TSV SETTINGS max_generic_compression_threads = 8"
    gzip -t "$file"
    [ "$(gzip -dc "$file" | md5sum)" = "$reference" ]
    rm -f "$file"
}

# Level 9 engages the parallel deflater.
check_outfile_level 9 && echo "level 9 with parallel compression ok"
# The maximum level must also work with the setting enabled: it exceeds the range of the parallel deflater
# and must fall back to the serial writer instead of failing.
check_outfile_level "$max_level" && echo "build max level with parallel compression ok"

# The HTTP response path validates `http_zlib_compression_level` against the same range.
URL="${CLICKHOUSE_URL}&enable_http_compression=1&max_generic_compression_threads=8&http_zlib_compression_level=${max_level}"
BODY="${CLICKHOUSE_TMP}/04828_http_test.tsv.gz"
rm -f "$BODY"
${CLICKHOUSE_CURL} -sS -H 'Accept-Encoding: gzip' "$URL" -d "$query FORMAT TSV" -o "$BODY"
gzip -t "$BODY"
[ "$(gzip -dc "$BODY" | md5sum)" = "$reference" ] && echo "http response at build max level with parallel compression ok"
rm -f "$BODY"
