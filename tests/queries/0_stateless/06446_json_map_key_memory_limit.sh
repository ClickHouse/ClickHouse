#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A JSON key is decoded into a temporary string before it is parsed. That string obeys the memory limit.

DATA_FILE=${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}.json
trap 'rm -f "$DATA_FILE"' EXIT

function read_map()
{
    $CLICKHOUSE_LOCAL --input-format JSONEachRow --structure 'm Map(Bool, UInt8)' \
        -q "SELECT m FROM table SETTINGS max_memory_usage = 50000000, input_format_parallel_parsing = 0" < "$DATA_FILE" 2>&1
}

{ printf '{"m":{"'; head -c 100000000 /dev/zero | tr '\0' 'a'; printf '":1}}\n'; } > "$DATA_FILE"
read_map | grep -oE 'MEMORY_LIMIT_EXCEEDED|CANNOT_PARSE_BOOL' | head -1

# The limit is enough for a short key.
echo '{"m":{"true":1}}' > "$DATA_FILE"
read_map
