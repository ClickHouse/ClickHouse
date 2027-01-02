#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The overlay of two geometries is one call per row, and each row below takes minutes.
# The deadline must be observed in the middle of the row. The oracle is the outer `timeout`.

check()
{
    if timeout 30 ${CLICKHOUSE_CLIENT} --max_execution_time 1 --query "$2" 2>&1 | grep -q -F 'TIMEOUT_EXCEEDED'
    then
        echo "$1: stopped at the deadline"
    else
        echo "$1: still running after 30 seconds"
    fi
}

# The self turns of 65536 bars: the boxes of all their sections overlap.
POINTS="arrayConcat([(0., 0.)], arrayMap(i -> (0., 3.4028234663852886e38 * i), range(16)), arrayMap(i -> (20. - (1.25 * i), 0.), range(16)), arrayMap(i -> (materialize(20.), 10. - (0.625 - i)), range(100)), arrayMap(i -> (1.25 * i, 10.), range(16)))"
BARS="arrayMap(k -> [[(k, -2.), (k + 2., -2.), (-2., k), (k + 2., 2.), (k, 2.)]], arrayMap(j -> (j * 1.), range(65536)))"

for function in polygonsUnionCartesian polygonsIntersectionCartesian polygonsSymDifferenceCartesian
do
    check "${function}" "SELECT length(${function}([[${POINTS}]], ${BARS}))"
done

check "polygonsUnionSpherical" "
    SELECT length(polygonsUnionSpherical(
        [[[(0., 0.), (0., 0.1), (0.2, 0.1), (materialize(0.2), 0.)]]],
        arrayMap(k -> [[(k, -0.02), (k + 0.02, -0.02), (-0.02, k), (k + 0.02, 0.02), (k, 0.02)]], arrayMap(j -> (j * 0.001), range(65536)))))"

# Two polygons of one ring each: the turns between them only. Every segment of the two combs crosses the same strip.
check "polygonsUnionCartesian of two rings" "
    WITH arrayConcat(arrayFlatten(arrayMap(k -> [(materialize(-1.), k * 1e-6), (1., k * 1.)], range(50000))), [(2., 50000.), (-2., 50000.), (-2., -1.)]) AS a
    SELECT length(polygonsUnionCartesian([a], [arrayMap(p -> (p.1, p.2 + 5e-7), a)]))"

# No turns at all: every hole looks for its ring among the 500000 points of the comb.
check "polygonsUnionCartesian of a polygon with holes" "
    WITH arrayConcat(
        [arrayConcat(
            [(materialize(0.), 0.), (0., 4.), (4., 4.), (4., 0.), (0.8, 0.), (0.8, 2.), (0.6, 2.), (0.6, 0.06)],
            arrayMap(i -> (if(i % 2 = 0, 0.55, 0.05), 0.05 * (1 - i / 500000)), range(500000)))],
        arrayMap(h -> arrayMap(p -> (0.1 + 0.0015 * (h % 256) + p.1, 0.1 + 0.00125 * intDiv(h, 256) + p.2),
            [(0., 0.), (0.0005, 0.), (0.0005, 0.0005), (0., 0.0005)]), range(131072))) AS a
    SELECT length(polygonsUnionCartesian([a], [[(5., 5.), (5., 6.), (6., 6.), (6., 5.)]]))"
