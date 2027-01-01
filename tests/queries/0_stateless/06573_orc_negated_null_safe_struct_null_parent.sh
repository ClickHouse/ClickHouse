#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The file has two row groups of 1000 rows of `t Nullable(Tuple(y Nullable(Int64)))`. In the first one `t` is NULL
# in the even rows and `t.y = 5` in the odd rows, in the second one `t.y` is the row number. As a STRUCT field has
# no value where its struct is NULL, the writer does not count those rows in the statistics of `t.y`: the first row
# group has `t.y` in [5, 5] without NULLs (made once with a patched ClickHouse writer).
# `t.y <=> 5` is false for the rows with a NULL `t`, so `NOT (t.y <=> 5)` is true there and the row group must be read.

cp "$CUR_DIR/data_orc/struct_null_parent_field_statistics.orc" "$USER_FILES_PATH/${CLICKHOUSE_DATABASE}_06572.orc"

$CLICKHOUSE_CLIENT --multiquery <<'SQL'
SET input_format_orc_filter_push_down = 1;

SELECT 'nullable parent', count(), countIf(t.y IS NULL)
FROM file(currentDatabase() || '_06572.orc', ORC, 't Nullable(Tuple(y Nullable(Int64)))') WHERE NOT (t.y <=> 5);
SELECT 'nullable parent', count(), countIf(t.y IS NULL)
FROM file(currentDatabase() || '_06572.orc', ORC, 't Nullable(Tuple(y Nullable(Int64)))') WHERE NOT (t.y <=> 5)
    SETTINGS input_format_orc_filter_push_down = 0;

SELECT 'parent', count(), countIf(t.y IS NULL)
FROM file(currentDatabase() || '_06572.orc', ORC, 't Tuple(y Nullable(Int64))') WHERE NOT (t.y <=> 5);
SELECT 'parent', count(), countIf(t.y IS NULL)
FROM file(currentDatabase() || '_06572.orc', ORC, 't Tuple(y Nullable(Int64))') WHERE NOT (t.y <=> 5)
    SETTINGS input_format_orc_filter_push_down = 0;

SELECT 'is not distinct from', count(), countIf(t.y IS NULL)
FROM file(currentDatabase() || '_06572.orc', ORC, 't Nullable(Tuple(y Nullable(Int64)))') WHERE NOT (t.y IS NOT DISTINCT FROM 5);
SQL

rm -f "$USER_FILES_PATH/${CLICKHOUSE_DATABASE}_06572.orc"
