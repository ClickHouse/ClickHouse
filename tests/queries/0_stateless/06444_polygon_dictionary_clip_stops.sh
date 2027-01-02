#!/usr/bin/env bash
# Tags: no-cpu-s390x
# no-cpu-s390x: CI runs this build under emulation, about 40 times slower: there a reload that the deadline stops can also take more than 60 seconds.

# The deadline of a reload stops the grid build of a polygon dictionary also inside the clip of one polygon by one cell.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MIN_INTERSECTIONS 0 MAX_DEPTH 1` gives 16 cells, so the dictionary of one polygon is built in 16 clips.
# Each polygon below makes one clip take minutes, each in another stage of it.
# The oracle is the outer `timeout`: the deadline is also checked between two clips, so the reload fails with the same error in the end.
check()
{
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
        INSERT INTO polygons SELECT $2, 'a';
        CREATE DICTIONARY polygon_dict (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
        SOURCE(CLICKHOUSE(TABLE 'polygons')) LAYOUT(POLYGON_INDEX_CELL(MIN_INTERSECTIONS 0 MAX_DEPTH 1)) LIFETIME(0)
        SETTINGS(dictionary_lazy_load = 1);
    "

    if timeout 60 $CLICKHOUSE_CLIENT --max_execution_time 2 -q "SYSTEM RELOAD DICTIONARY polygon_dict" 2>&1 | grep -q -F 'TIMEOUT_EXCEEDED'
    then
        echo "$1: stopped at the deadline"
    else
        echo "$1: still running after 60 seconds"
    fi

    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY polygon_dict; DROP TABLE polygons"
}

# A star with all its vertices on one line: many turns start on the same segment.
check "enrichment of the turns" "[[arrayMap(k ->
    (if(k % 2 = 0, 500., 0.5) * sin(2 * pi() * (k + 0.5) / 10000), if(k % 2 = 0, 500., 0.5) * sin(2 * pi() * (k + 0.5) / 10000)),
    range(262143))]]"

# Segments of a huge height that cross each other: one connected component of many turns.
check "traversal" "[[arrayMap(k ->
    (if(k % 2 = 0, 1000., 1.), if(k % 2 = 0, 9223372036854776000., 1.) * sin(k * 2 * pi() / 12000)),
    range(12000))]]"

# A ring of 500000 points, most of them in a comb at the bottom, with 131072 holes: every hole looks for its ring.
check "assembly of the rings" "[arrayConcat(
    [arrayConcat(
        [(0., 0.), (0., 4.), (4., 4.), (4., 0.), (0.8, 0.), (0.8, 2.), (0.6, 2.), (0.6, 0.06)],
        arrayMap(i -> (if(i % 2 = 0, 0.55, 0.05), 0.05 * (1 - i / 500000)), range(500000)))],
    arrayMap(h -> arrayMap(p -> (0.1 + 0.0015 * (h % 256) + p.1, 0.1 + 0.00125 * intDiv(h, 256) + p.2),
        [(0., 0.), (0.0005, 0.), (0.0005, 0.0005), (0., 0.0005)]), range(131072)))]"

# A square with 65536 holes that overlap each other: the search for turns compares every pair of them.
check "search for turns" "[arrayConcat(
    [[(-10., -10.), (-10., 70000.), (70000., 70000.), (70000., -10.)]],
    arrayMap(k -> [(k, -2.), (k + 2., -2.), (-2., k), (k + 2., 2.), (k, 2.)], arrayMap(j -> j * 1., range(65536))))]"
