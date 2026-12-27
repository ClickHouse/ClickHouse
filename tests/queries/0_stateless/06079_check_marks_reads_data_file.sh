#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}/data" -q "
    CREATE TABLE t (v UInt64) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, index_granularity = 100, compress_marks = 0;
    INSERT INTO t SELECT number FROM numbers(1000);
"

PART_PATH=$(${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}/data" -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active")

${CLICKHOUSE_BINARY} check-marks "${PART_PATH}"/*.mrk2 "${PART_PATH}"/*.bin > /dev/null && echo "valid marks OK"

printf '\x00\x00\x00\x00\x00\x00\x00\x00\x39\x30\x00\x00\x00\x00\x00\x00' > "${WORKING_DIR}/beyond_block.mrk"
${CLICKHOUSE_BINARY} check-marks "${WORKING_DIR}/beyond_block.mrk" "${PART_PATH}"/*.bin 2>&1 | grep -c -m1 "Required to move position beyond the decompressed block"

touch "${WORKING_DIR}/empty.bin"
printf '\x00\x00\x00\x40\x00\x00\x00\x00\x39\x30\x00\x00\x00\x00\x00\x00' > "${WORKING_DIR}/beyond_file.mrk"
${CLICKHOUSE_BINARY} check-marks "${WORKING_DIR}/beyond_file.mrk" "${WORKING_DIR}/empty.bin" 2>&1 | grep -c -m1 "points beyond the end of the compressed file"

rm -rf "${WORKING_DIR}"
