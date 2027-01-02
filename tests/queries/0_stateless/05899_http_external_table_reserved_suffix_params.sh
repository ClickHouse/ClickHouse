#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In a multipart/form-data request, the URL parameters `<table>_format`, `<table>_types`,
# `<table>_structure`, `<table>_decompress` and `<table>_disable_checksum` describe the external
# tables and are not settings. A query parameter or a parameter declared by a handler whose name
# happens to end with one of these suffixes is not such metadata, and must still reach the query.

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
HANDLER="h_${CLICKHOUSE_DATABASE}"
HANDLER_URL="/h_${CLICKHOUSE_DATABASE}/suffixes"

trap '$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$HANDLER\`"' EXIT

$CLICKHOUSE_CLIENT -q "
CREATE HANDLER \`$HANDLER\` URL '${HANDLER_URL}' METHODS (POST) AS
SELECT {codec_decompress:String}, {flag_disable_checksum:UInt8}, {out_format:String}, {col_types:String}, {tab_structure:String},
    (SELECT sum(x) FROM ext) FORMAT TSV"

HANDLER_PARAMS="codec_decompress=a&flag_disable_checksum=1&out_format=b&col_types=c&tab_structure=d"
QUERY_PARAMS="param_codec_decompress=a&param_flag_disable_checksum=1&param_out_format=b&param_col_types=c&param_tab_structure=d"

echo 'Query parameters of the dynamic handler'
printf '1\n2\n3\n' | ${CLICKHOUSE_CURL} -sS --globoff -F "ext=@-" \
    "${CLICKHOUSE_URL}&ext_structure=x+UInt64&ext_format=TSV&${QUERY_PARAMS}&query=SELECT+{codec_decompress:String},{flag_disable_checksum:UInt8},{out_format:String},{col_types:String},{tab_structure:String},(SELECT+sum(x)+FROM+ext)"

echo 'Parameters declared by a handler'
printf '1\n2\n3\n' | ${CLICKHOUSE_CURL} -sS -F "ext=@-" \
    "${BASE}${HANDLER_URL}?ext_structure=x+UInt64&ext_format=TSV&${HANDLER_PARAMS}"

echo 'Query parameters passed to a handler'
printf '1\n2\n3\n' | ${CLICKHOUSE_CURL} -sS -F "ext=@-" \
    "${BASE}${HANDLER_URL}?ext_structure=x+UInt64&ext_format=TSV&${QUERY_PARAMS}"

echo 'The metadata of a compressed external table is still not a setting'
printf '1\n2\n3\n' | ${CLICKHOUSE_COMPRESSOR} | ${CLICKHOUSE_CURL} -sS -F "ext=@-" \
    "${CLICKHOUSE_URL}&ext_structure=x+UInt64&ext_format=TSV&ext_decompress=1&ext_disable_checksum=0&query=SELECT+sum(x)+FROM+ext"
