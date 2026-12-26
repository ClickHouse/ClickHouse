#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Older definitions could repeat a setting around its alias. The new table inherits the effective value.
$CLICKHOUSE_LOCAL --path "$dir" -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS enable_block_number_column = 1"
metadata="$dir/metadata/default/src.sql"
sed -i 's/enable_block_number_column = 1/enable_block_number_column = 1, allow_experimental_block_number_column = 0, enable_block_number_column = 1/' "$metadata"
grep -qF "allow_experimental_block_number_column = 0" "$metadata" || exit 1

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
CREATE TABLE dst AS src SETTINGS index_granularity = 8192;

INSERT INTO src VALUES (1);
INSERT INTO src VALUES (2);
INSERT INTO dst VALUES (1);
INSERT INTO dst VALUES (2);
OPTIMIZE TABLE src FINAL;
OPTIMIZE TABLE dst FINAL;
SELECT table, count() FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('src', 'dst') AND column = '_block_number' AND active
GROUP BY table ORDER BY table;

DROP TABLE src;
DROP TABLE dst;

-- An explicit setting of the new table wins over an inherited one also when it is spelled as an alias.
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1;
CREATE TABLE dst AS src SETTINGS allow_experimental_block_number_column = 0;
INSERT INTO dst VALUES (1);
INSERT INTO dst VALUES (2);
OPTIMIZE TABLE dst FINAL;
SELECT count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'dst' AND column = '_block_number' AND active;

DROP TABLE src;
DROP TABLE dst;
SQL

rm -rf "$dir"
