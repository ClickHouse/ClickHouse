#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL -q "
SELECT '=== the index of the chunks is read only for the chunks column ===';
SELECT num_messages FROM file('$TMP_DIR/damaged_chunk_index.mcap', MCAPMetadata);
SELECT chunks FROM file('$TMP_DIR/damaged_chunk_index.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }

SELECT '=== the files whose other columns do not depend on the chunks column ===';
SELECT _file FROM
(
    SELECT _file, * EXCEPT chunks FROM file('$TMP_DIR/valid/*.mcap', MCAPMetadata)
    INTERSECT
    SELECT _file, * EXCEPT chunks FROM file('$TMP_DIR/valid/*.mcap', MCAPMetadata) WHERE NOT ignore(chunks)
)
ORDER BY _file"
