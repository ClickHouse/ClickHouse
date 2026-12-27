#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge of this table gives `n.a` and `n.b` different sizes. The table must be loaded like one that already exists, whatever `CREATE` accepts,
# so `share_nested_offsets` is changed in the stored definition of an empty table.

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"

$CLICKHOUSE_LOCAL --path "$path" --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t
    (
        k UInt32,
        \`n.a\` SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
        \`n.b\` SimpleAggregateFunction(any, Array(UInt64))
    )
    ENGINE = AggregatingMergeTree ORDER BY k
    SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
"

find "$path/store" -name t.sql -exec sed -i 's/share_nested_offsets = 0/share_nested_offsets = 1/' {} +

$CLICKHOUSE_LOCAL --path "$path" --query "
    SELECT extract(create_table_query, 'share_nested_offsets = [01]') FROM system.tables WHERE database = 'd' AND name = 't';
    SET optimize_on_insert = 0;
    INSERT INTO d.t VALUES (1, [1], [10]);
    INSERT INTO d.t VALUES (1, [2], [20]);
"

$CLICKHOUSE_LOCAL --path "$path" --query "OPTIMIZE TABLE d.t FINAL" 2>&1 \
    | grep -oE "Elements 'n.a' and 'n.b' of Nested data structure 'n'|share_nested_offsets = 0|SIZES_OF_ARRAYS_DONT_MATCH"

$CLICKHOUSE_LOCAL --path "$path" --query "SELECT * FROM d.t ORDER BY ALL"

rm -rf "$path"
