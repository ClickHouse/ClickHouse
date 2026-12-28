#!/usr/bin/env bash

# A reload that exceeds its time limit or is killed stops the grid build of the polygon dictionary it started.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The dictionary of 06070_polygon_dictionary_grid_build_stops (and the same source with the `POLYGON_INDEX_EACH` layout) with 60 instead of 600 points on each side of a tooth.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE polygons (polygon Array(Array(Array(Tuple(Float64, Float64)))), id UInt32) ENGINE = Memory;
    INSERT INTO polygons
    WITH 256 AS teeth, 60 AS points, 0.001 AS base
    SELECT [[arrayConcat([(0., 0.), (1., 0.), (1., base)],
        arrayFlatten(arrayMap(i -> arrayConcat(
            arrayMap(j -> ((i + 0.35 + k / 16) / teeth, base + j * (1 - base) / points), range(points + 1)),
            arrayMap(j -> ((i + 0.1 + k / 16) / teeth, 1 - j * (1 - base) / points), range(points + 1))),
            reverse(range(teeth)))),
        [(0., base), (0., 0.)])]], toUInt32(k)
    FROM (SELECT number AS k FROM numbers(8));
    INSERT INTO polygons VALUES ([[[(16.5, 16.5), (17., 16.5), (17., 17.), (16.5, 17.), (16.5, 16.5)]]], 8);
    CREATE DICTIONARY polygon_dict (polygon Array(Array(Array(Tuple(Float64, Float64)))), id UInt32) PRIMARY KEY polygon
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LAYOUT(POLYGON_INDEX_CELL(MAX_DEPTH 5)) LIFETIME(0)
    SETTINGS(dictionary_lazy_load = 1);
    CREATE DICTIONARY polygon_dict_each (polygon Array(Array(Array(Tuple(Float64, Float64)))), id UInt32) PRIMARY KEY polygon
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LAYOUT(POLYGON_INDEX_EACH(MAX_DEPTH 5)) LIFETIME(0)
    SETTINGS(dictionary_lazy_load = 1);
"

function dictionary_failed_with()
{
    $CLICKHOUSE_CLIENT -q "SELECT last_exception LIKE '%$2%' FROM system.dictionaries WHERE database = currentDatabase() AND name = '$1'"
}

# The loading of a reload that exceeds its time limit fails, so its build ended.
$CLICKHOUSE_CLIENT --max_execution_time 2 -q "SYSTEM RELOAD DICTIONARY polygon_dict" >/dev/null 2>&1
dictionary_failed_with polygon_dict TIMEOUT_EXCEEDED
$CLICKHOUSE_CLIENT --max_execution_time 2 -q "SYSTEM RELOAD DICTIONARY polygon_dict_each" >/dev/null 2>&1
dictionary_failed_with polygon_dict_each TIMEOUT_EXCEEDED

# A loading runs in the thread group of the query that started it, so `system.stack_trace` shows its thread with that query id.
function loading_threads()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.stack_trace WHERE thread_name = 'ExternalLoader' AND query_id = '$1'"
}

function wait_started()
{
    for _ in {1..600}; do
        [ "$(loading_threads "$1")" -gt 0 ] && { echo 1; return; }
        sleep 0.1
    done
    echo 0
}

killed="${CLICKHOUSE_DATABASE}_reload_killed"
$CLICKHOUSE_CLIENT --query_id "$killed" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY polygon_dict" >/dev/null 2>&1 &
wait_started "$killed"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$killed' ASYNC FORMAT Null"
wait
dictionary_failed_with polygon_dict QUERY_WAS_CANCELLED

$CLICKHOUSE_CLIENT -q "DROP DICTIONARY polygon_dict; DROP DICTIONARY polygon_dict_each; DROP TABLE polygons"
