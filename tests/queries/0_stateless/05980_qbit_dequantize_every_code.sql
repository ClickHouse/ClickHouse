-- Every raw code at every position of a 20-dimension vector (positions 0-15 are dequantized 8 at a time, 16-19 one at a time)
-- reconstructs the same level as that code alone in a 1-dimension vector, at every precision.
DROP TABLE IF EXISTS qbit_every_code;
CREATE TABLE qbit_every_code (codes Array(Int8), vec QBit(Int8, 20)) ENGINE = Memory;
INSERT INTO qbit_every_code SELECT arrayMap(i -> toInt8(((number + 37 * i) % 256) - 128), range(20)) AS a, a FROM numbers(256);
SELECT 2 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 2) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 2) AS rhs FROM qbit_every_code);
SELECT 3 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 3) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 3) AS rhs FROM qbit_every_code);
SELECT 4 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 4) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 4) AS rhs FROM qbit_every_code);
SELECT 5 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 5) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 5) AS rhs FROM qbit_every_code);
SELECT 6 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 6) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 6) AS rhs FROM qbit_every_code);
SELECT 7 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 7) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 7) AS rhs FROM qbit_every_code);
SELECT 8 AS p, count(), countIf(lhs != rhs) FROM (SELECT arrayJoin(range(20)) AS k,
    dotProductTransposedQuantized(vec, arrayMap(i -> toFloat32(i = k), range(20)), 8) AS lhs,
    dotProductTransposedQuantized(CAST([codes[k + 1]] AS QBit(Int8, 1)), [toFloat32(1)], 8) AS rhs FROM qbit_every_code);
DROP TABLE qbit_every_code;
