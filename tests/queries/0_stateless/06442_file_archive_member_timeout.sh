#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
archive=$(mktemp "${CLICKHOUSE_TMP}/members.XXXXXXXX.zip")
trap 'rm -f "$archive"' EXIT

# No member matches, so schema inference must scan the whole archive unless interrupted.
python3 - "$archive" <<'PY'
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1], 'w') as archive:
    for i in range(50000):
        archive.writestr(f'{i}.txt', b'1\n')
PY

query="DESCRIBE file('$archive :: *.csv', 'CSV') SETTINGS schema_inference_use_cache_for_file = 0"
for limit in 0 0.001; do
    result=$($CLICKHOUSE_LOCAL --query "$query, max_execution_time = $limit" 2>&1) && exit 1
    echo "$result" | grep -oE 'CANNOT_EXTRACT_TABLE_STRUCTURE|TIMEOUT_EXCEEDED' | head -1
done

$CLICKHOUSE_LOCAL --query "SELECT count() FROM file('$archive :: 49999*.txt', 'CSV') SETTINGS schema_inference_use_cache_for_file = 0"
