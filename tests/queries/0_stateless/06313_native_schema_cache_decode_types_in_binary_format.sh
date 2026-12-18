#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}".native "${DATA_FILE}"_defaults.native' EXIT

# With type names, 05 is the length of `UInt8`. In the binary type encoding it is `UInt128`, and the next 16 bytes are
# its value, or an invalid defaults mask marker 85 for NativeWithDefaults.
printf '\x01\x01\x01x\x05UInt8\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b' > "${DATA_FILE}.native"
printf '\x01\x01\x01x\x05UInt8\x00\x01' > "${DATA_FILE}_defaults.native"
# A cache entry is dropped when the file is not older than the entry.
touch -d '2020-01-01' "${DATA_FILE}.native" "${DATA_FILE}_defaults.native"

${CLICKHOUSE_LOCAL} --ignore-error --multiquery --query "
    SET schema_inference_use_cache_for_file = 1;
    DESC file('${DATA_FILE}.native', 'Native') SETTINGS input_format_native_decode_types_in_binary_format = 0;
    DESC file('${DATA_FILE}.native', 'Native') SETTINGS input_format_native_decode_types_in_binary_format = 1;
    DESC file('${DATA_FILE}_defaults.native', 'NativeWithDefaults') SETTINGS input_format_native_decode_types_in_binary_format = 0;
    DESC file('${DATA_FILE}_defaults.native', 'NativeWithDefaults') SETTINGS input_format_native_decode_types_in_binary_format = 1;
" 2>&1 | grep -oE '^x.*|CANNOT_EXTRACT_TABLE_STRUCTURE' | cut -f1,2
