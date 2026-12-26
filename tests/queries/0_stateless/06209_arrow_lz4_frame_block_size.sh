#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Arrow format is not in the fasttest build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The LZ4 frames of the Arrow output declare 256 KiB blocks: the BD byte after the magic and the FLG byte is 0x50.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.arrows"
trap 'rm -f "${DATA_FILE}"' EXIT

$CLICKHOUSE_LOCAL -q "SELECT number FROM numbers(1000) SETTINGS output_format_arrow_compression_method = 'lz4_frame' FORMAT ArrowStream" > "${DATA_FILE}"
$CLICKHOUSE_LOCAL -q "SELECT substring(hex(c), position(hex(c), '04224D18') + 10, 2) FROM file('${DATA_FILE}', RawBLOB, 'c String')"
$CLICKHOUSE_LOCAL -q "SELECT sum(number) FROM file('${DATA_FILE}', ArrowStream)"
