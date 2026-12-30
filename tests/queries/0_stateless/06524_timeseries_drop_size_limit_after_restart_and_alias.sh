#!/usr/bin/env bash
# The size limit of a `TimeSeries` table covers inner tables that are not loaded yet, and the target of an `Alias`
# that stands in place of an inner table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"

echo "--- DROP as the first query after a restart"
$CLICKHOUSE_LOCAL --path "$path" --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.ts ENGINE = TimeSeries;
    INSERT INTO d.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);
"
$CLICKHOUSE_LOCAL --path "$path" -q "DROP TABLE d.ts SYNC SETTINGS max_table_size_to_drop = 1" 2>&1 | grep -oE '\([A-Z_]+\)' | head -n1
$CLICKHOUSE_LOCAL --path "$path" -q "SELECT count() FROM system.tables WHERE database = 'd' AND name = 'ts'"
rm -rf "$path"

echo "--- an Alias in place of an inner table"
$CLICKHOUSE_LOCAL --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE m ENGINE = Memory;
    CREATE TABLE m.ts ENGINE = TimeSeries;
    CREATE TABLE m.big (s String) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO m.big SELECT randomPrintableASCII(1000) FROM numbers(1000);
    DROP TABLE m.\`.inner.tags.ts\`;
    CREATE TABLE m.\`.inner.tags.ts\` ENGINE = Alias(m, big);

    TRUNCATE TABLE m.ts SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
    SELECT 'refused', count() FROM m.big;
    TRUNCATE TABLE m.ts SETTINGS max_table_size_to_drop = 0;
    SELECT 'no limit', count() FROM m.big;

    -- DROP leaves the target of the alias intact, so its size does not matter.
    INSERT INTO m.big SELECT randomPrintableASCII(1000) FROM numbers(1000);
    DROP TABLE m.ts SETTINGS max_table_size_to_drop = 300000;
    SELECT 'dropped', count() FROM m.big;
"
