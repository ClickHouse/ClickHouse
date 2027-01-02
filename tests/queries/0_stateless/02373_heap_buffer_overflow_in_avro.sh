#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

cp "$CURDIR"/data_avro/corrupted.avro "$USER_FILES_PATH"/

# Parallel parsing can reject the truncated container in its segmentator, before the decoder this test covers
# gets to it, so it is disabled.
if $CLICKHOUSE_CLIENT -q "select * from file(corrupted.avro) settings input_format_parallel_parsing = 0" >/dev/null 2>&1; then
    echo "FAIL"
elif $CLICKHOUSE_CLIENT -q "SELECT 1" >/dev/null 2>&1; then
    echo "OK"
else
    echo "FAIL"
fi
