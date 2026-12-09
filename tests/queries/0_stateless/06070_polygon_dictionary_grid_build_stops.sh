#!/usr/bin/env bash

# A forced reload stops the grid build of the polygon dictionary loading it replaces, and dropping the dictionary
# stops its grid build, also after the queries that started the loadings have returned.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Eight combs of 256 thin teeth with 600 points on each side of a tooth: every cell they fill crosses a tooth of every
# comb and none is covered, so the full build takes minutes while its memory stays small. The far square stretches the
# bounding box, so the combs fill one cell of the second level and one thread builds them.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE polygons (polygon Array(Array(Array(Tuple(Float64, Float64)))), id UInt32) ENGINE = Memory;
    INSERT INTO polygons
    WITH 256 AS teeth, 600 AS points, 0.001 AS base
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
"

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

# A capture can miss a thread, so a loading counts as stopped after three empty captures in a row.
function wait_stopped()
{
    local empty=0
    for _ in {1..200}; do
        if [ "$(loading_threads "$1")" = 0 ]; then
            empty=$((empty + 1))
            [ "$empty" -ge 3 ] && { echo 1; return; }
        else
            empty=0
        fi
        sleep 0.1
    done
    echo 0
}

first="${CLICKHOUSE_DATABASE}_reload_1"
second="${CLICKHOUSE_DATABASE}_reload_2"

$CLICKHOUSE_CLIENT --query_id "$first" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY polygon_dict" >/dev/null 2>&1 &
wait_started "$first"

# The second reload replaces the running loading: the first build stops and the second one keeps running.
$CLICKHOUSE_CLIENT --query_id "$second" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY polygon_dict" >/dev/null 2>&1 &
wait_stopped "$first"
wait_started "$second"

$CLICKHOUSE_CLIENT -q "DROP DICTIONARY polygon_dict"
wait
wait_stopped "$second"

$CLICKHOUSE_CLIENT -q "DROP TABLE polygons"
