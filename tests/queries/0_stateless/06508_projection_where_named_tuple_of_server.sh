#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The settings of the command line are those of the server for `clickhouse-local`, and a projection is resolved with them.

settings="
    SET enable_parallel_replicas = 0;
    SET optimize_use_projections = 1, prefer_optimize_projection = 1, optimize_use_implicit_projections = 0, optimize_read_in_order = 0;
"

function create_table()
{
    echo "
        CREATE TABLE t
        (
            x UInt8,
            k UInt8,
            PROJECTION p_agg (SELECT k, count() WHERE $1 GROUP BY k),
            PROJECTION p_normal (SELECT x, k WHERE $1 ORDER BY k)
        )
        ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO t VALUES (1, 1), (2, 2), (3, 3);
    "
}

echo "the tuple has names in the projection and no names in the query"
condition="toJSONString(tuple(x)) < '{\"x\":3}'"
$CLICKHOUSE_LOCAL --enable_named_columns_in_function_tuple=1 --query "
    $settings
    $(create_table "$condition")
    SELECT name, rows FROM system.projection_parts WHERE active AND database = currentDatabase() AND table = 't' ORDER BY name;
    SELECT count() FROM t WHERE $condition SETTINGS enable_named_columns_in_function_tuple = 0;
    SELECT DISTINCT k FROM t WHERE $condition ORDER BY k SETTINGS enable_named_columns_in_function_tuple = 0;
    SELECT k FROM t WHERE $condition ORDER BY k SETTINGS enable_named_columns_in_function_tuple = 0;
"

echo "no names in both"
condition="toJSONString(tuple(x)) < '[3]'"
$CLICKHOUSE_LOCAL --query "
    $settings
    $(create_table "$condition")
    SELECT count() FROM t WHERE $condition SETTINGS force_optimize_projection = 1;
    SELECT DISTINCT k FROM t WHERE $condition ORDER BY k SETTINGS force_optimize_projection = 1;
    SELECT k FROM t WHERE $condition ORDER BY k SETTINGS force_optimize_projection = 1;
"
