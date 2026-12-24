#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In a multipart/form-data request, a URL parameter ending with `_decompress` or `_disable_checksum`
# is the metadata of an external table only when this request uploads an external table of that name.
# Otherwise it is an unrecognized parameter: without `http_allow_filters_as_unrecognized_url_parameters`
# it fails as an unknown setting instead of being silently ignored.

echo 'Unknown setting'
for param in foo_decompress foo_disable_checksum
do
    printf '1\n' | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
        "${CLICKHOUSE_URL}&query=SELECT+count()+FROM+ext&ext_structure=x+UInt8&ext_format=TSV&${param}=1" | grep -o -m1 'UNKNOWN_SETTING'
done

echo 'Historical suffixes are still ignored'
printf '1\n' | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${CLICKHOUSE_URL}&query=SELECT+count()+FROM+ext&ext_structure=x+UInt8&ext_format=TSV&foo_format=TSV&foo_structure=y+UInt8"

# A temporary table of the session does not make a parameter the metadata of an external table:
# only the tables uploaded by the current request count.
echo 'Session temporary table'
SESSION="${CLICKHOUSE_DATABASE}_06188"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${SESSION}&query=CREATE+TEMPORARY+TABLE+codec+(x+UInt8)+ENGINE+=+Memory"
printf '0\n1\n' | ${CLICKHOUSE_CURL} -sS -F 'ext=@-' \
    "${CLICKHOUSE_URL}&session_id=${SESSION}&http_allow_filters_as_unrecognized_url_parameters=1&query=SELECT+*+FROM+ext&ext_structure=codec_decompress+UInt8&ext_format=TSV&codec_decompress=1"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${SESSION}&close_session=1&query=SELECT+1" > /dev/null
