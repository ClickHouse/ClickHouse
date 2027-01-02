#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In a multipart/form-data request, a URL parameter ending with `_format`, `_types`, `_structure`,
# `_decompress` or `_disable_checksum` describes an external table only when an external table with
# that name is uploaded. Otherwise, with `http_allow_filters_as_unrecognized_url_parameters`, it is a
# filter on a column, like any other unrecognized parameter.

URL="${CLICKHOUSE_URL}&http_allow_filters_as_unrecognized_url_parameters=1&ext_format=TSV"

echo 'Filters whose names end with the reserved suffixes'
for col in codec_decompress flag_disable_checksum out_format col_types tab_structure
do
    printf '0\n1\n' | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
        "${URL}&ext_structure=${col}+UInt8&${col}=1&query=SELECT+*+FROM+ext"
done

echo 'The metadata of an uploaded external table is not a filter'
printf '1\n2\n3\n' | ${CLICKHOUSE_COMPRESSOR} | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${URL}&ext_structure=x+UInt64&ext_decompress=1&ext_disable_checksum=0&query=SELECT+sum(x)+FROM+ext"
