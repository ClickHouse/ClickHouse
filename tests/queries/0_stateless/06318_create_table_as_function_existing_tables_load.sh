#!/usr/bin/env bash

# Tables created `AS numbers(...)`, `AS values(...)` and `AS view(...)` before such a query was refused keep loading
# from their stored definitions and can be attached again. A new one, and a copy of one, is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

# With the server setting off the tables are stored as written.
${CLICKHOUSE_LOCAL} --path "$dir" -q "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t_numbers AS numbers(3);
    CREATE TABLE d.t_values AS values('x UInt8', 1, 2);
    CREATE TABLE d.t_view AS view(SELECT number AS x FROM numbers(2));
" -- --create_table_as_table_function_with_engine=0

# The default setting: the stored tables are loaded at startup.
${CLICKHOUSE_LOCAL} --path "$dir" -q "
    SELECT name, create_table_query FROM system.tables WHERE database = 'd' ORDER BY name FORMAT TSVRaw;
    SELECT count() FROM d.t_numbers;
    SELECT count() FROM d.t_values;
    SELECT count() FROM d.t_view;

    DETACH TABLE d.t_numbers;
    ATTACH TABLE d.t_numbers;
    SELECT count() FROM d.t_numbers;

    CREATE TABLE d.c AS d.t_numbers; -- { serverError SUPPORT_IS_DISABLED }
    CREATE TABLE d.c2 AS d.t_view; -- { serverError SUPPORT_IS_DISABLED }
    CREATE TABLE d.n AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }
    CREATE TABLE IF NOT EXISTS d.t_numbers AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }

    SELECT name FROM system.tables WHERE database = 'd' ORDER BY name;
"

rm -rf "$dir"
