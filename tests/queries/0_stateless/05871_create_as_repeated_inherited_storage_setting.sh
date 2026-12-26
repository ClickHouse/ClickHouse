#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Simulate a source table stored before duplicate settings were rejected.
$CLICKHOUSE_LOCAL --path "$dir" -q "CREATE TABLE src (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_wide_part = 2"
metadata="$dir/metadata/default/src.sql"
sed -i 's/min_bytes_for_wide_part = 2/min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2/' "$metadata"
grep -qF "min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2" "$metadata" || exit 1

# The new table inherits only the effective value.
$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
CREATE TABLE dst AS src SETTINGS index_granularity = 128;
CREATE TABLE plain AS src;
CREATE TABLE cloned CLONE AS src;
CREATE TABLE keyed AS src ORDER BY x;

SELECT name, extractAll(create_table_query, '(?:min_bytes_for_wide_part|index_granularity) = \\d+') FROM system.tables WHERE database = currentDatabase() AND name != 'src' ORDER BY name;
SQL

rm -rf "$dir"
