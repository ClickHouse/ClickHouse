#!/usr/bin/env bash
# Tags: no-fasttest
# Zero rows written to a `.lz4` file must produce a valid empty LZ4 frame:
# since lz4 v1.11.0, `LZ4F_compressEnd` fails if the frame header was not written.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FILE_NAME="${CLICKHOUSE_DATABASE}_05961.tsv.lz4"
FILE_PATH="${USER_FILES_PATH}/${FILE_NAME}"
rm -f "${FILE_PATH}"

${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('${FILE_NAME}', 'TSV', 'x UInt64') SELECT number FROM numbers(0)"
# The frame header (7 bytes with the preferences that ClickHouse uses) and the end mark (4 bytes).
wc -c < "${FILE_PATH}" | tr -d ' '
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM file('${FILE_NAME}', 'TSV', 'x UInt64')"

${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('${FILE_NAME}', 'TSV', 'x UInt64') SELECT number FROM numbers(3) SETTINGS engine_file_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "SELECT x FROM file('${FILE_NAME}', 'TSV', 'x UInt64') ORDER BY x"

rm -f "${FILE_PATH}"
