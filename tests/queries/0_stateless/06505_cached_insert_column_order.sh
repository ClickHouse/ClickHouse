#!/usr/bin/env bash
set -euo pipefail
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

file="$CLICKHOUSE_TEST_UNIQUE_NAME.jsonl"
trap 'rm -f "$file"' EXIT
printf '%s\n' '{"b":1,"a":2}' '{"b":3,"a":4}' > "$file"
# Make the file old enough to cache on the first read.
touch -t 200001010000 "$file"

$CLICKHOUSE_LOCAL -m -q "
SET schema_inference_use_cache_for_file = 1;
CREATE TABLE dst (a Int64, b Int64) ENGINE = Memory;
INSERT INTO dst SELECT * FROM (SELECT * FROM file('$file'));
SELECT * FROM dst ORDER BY a;
TRUNCATE TABLE dst;
INSERT INTO dst SELECT * FROM (SELECT * FROM file('$file'));
SELECT * FROM dst ORDER BY a;
TRUNCATE TABLE dst;
INSERT INTO dst SELECT * FROM file('$file') SETTINGS use_structure_from_insertion_table_in_table_functions = 0;
SELECT * FROM dst ORDER BY a;
TRUNCATE TABLE dst;
INSERT INTO dst SELECT * FROM file('$file') SETTINGS use_structure_from_insertion_table_in_table_functions = 0, schema_inference_hints = 'a Int64';
SELECT * FROM dst ORDER BY a;
-- The cached schema must retain the original file order.
SELECT * FROM file('$file') ORDER BY a;"
