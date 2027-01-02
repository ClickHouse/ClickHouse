#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The metadata of an external table is read with a case-insensitive lookup of the parameter name, so
# `EXT_structure` describes the uploaded table `ext`. Such a parameter has been consumed as the metadata
# of the table and must not also become a filter or an unknown setting.

echo 'Filters enabled'
printf '1\n' | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${CLICKHOUSE_URL}&query=SELECT+*+FROM+ext&http_allow_filters_as_unrecognized_url_parameters=1&EXT_structure=x+UInt8&EXT_format=TSV"

echo 'Compression flags'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=SELECT+number+AS+id+FROM+numbers(100)+FORMAT+Native&compress=1" | \
    ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${CLICKHOUSE_URL}&query=SELECT+sum(id)+FROM+ext&ext_structure=id+UInt64&ext_format=Native&EXT_decompress=1&EXT_disable_checksum=0"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=SELECT+number+AS+id+FROM+numbers(100)+FORMAT+Native&compress=1" | \
    ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${CLICKHOUSE_URL}&query=SELECT+sum(id)+FROM+ext&http_allow_filters_as_unrecognized_url_parameters=1&ext_structure=id+UInt64&ext_format=Native&EXT_decompress=1"
