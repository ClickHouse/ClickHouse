#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

for path in "$TMP_DIR"/malformed/*.mcap; do
    echo "SELECT '$(basename "$path")';"
    echo "SELECT * EXCEPT chunks FROM file('$path', MCAPMetadata) FORMAT Null; -- { serverError INCORRECT_DATA }"
done | $CLICKHOUSE_LOCAL
