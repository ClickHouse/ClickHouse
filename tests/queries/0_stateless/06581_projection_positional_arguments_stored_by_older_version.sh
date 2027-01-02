#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An older version stores a positional argument of a projection as written. A server with `enable_positional_arguments_for_projections`
# reads it as the column it refers to, also when an `ALTER` adds a column that would shift the position, and stores it that way.

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"

$CLICKHOUSE_LOCAL --path "$path" --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, x1 UInt64, PROJECTION p (SELECT COLUMNS('^x') APPLY(sum), k GROUP BY k)) ENGINE = MergeTree ORDER BY x1;
"

sed -i 's/GROUP BY k/GROUP BY 2/' "$path/metadata/d/t.sql"
grep -o 'GROUP BY .*' "$path/metadata/d/t.sql"

$CLICKHOUSE_LOCAL --path "$path" --enable_positional_arguments_for_projections 1 --query "
    SELECT query, sorting_key FROM system.projections WHERE database = 'd';
    ALTER TABLE d.t ADD COLUMN x2 UInt64;
"

$CLICKHOUSE_LOCAL --path "$path" --query "
    SELECT query, sorting_key FROM system.projections WHERE database = 'd';
    INSERT INTO d.t SELECT number % 3, number, number * 10 FROM numbers(10);
    SELECT k, sum(x1), sum(x2) FROM d.t GROUP BY k ORDER BY k
    SETTINGS force_optimize_projection = 1, optimize_aggregation_in_order = 0;
"

rm -rf "$path"
