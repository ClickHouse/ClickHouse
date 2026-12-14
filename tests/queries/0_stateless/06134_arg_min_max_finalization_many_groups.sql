-- The finalization of argMin, argMax, argAndMin and argAndMax inserts into the result of every group the value of
-- that group's own state, also for the `String` values kept outside the state. `number` is unique and the other
-- arguments are functions of it, so each result must match the one derived from max(number) or min(number) of the
-- same group: a result taken from another place is counted as a mismatch. The keys are `UInt64`, so that the hash
-- table can become two-level. The cases that need a two-level table read two streams (one stream stays single-level
-- unless it spills) and disable the adaptive aggregator, which keeps a table with so few keys single-level.

-- Many blocks of places, the last one shorter than the prefetch distances.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 10007) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
)
SETTINGS max_block_size = 1000;

-- Fewer places than the prefetch distances.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 7) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
);

-- Just above the larger prefetch distance.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 33) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
);

-- Two-level hash table.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 10007) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers_mt(30021) GROUP BY k
)
SETTINGS max_threads = 2, max_block_size = 1000, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1,
    group_by_two_level_threshold_bytes = 1;

-- External aggregation: the states are written to disk and merged back.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 10007) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
)
SETTINGS max_block_size = 16000, enable_adaptive_aggregator = 0, max_bytes_before_external_group_by = 1,
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

-- Without and with the adaptive aggregator.
SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 10007) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 0;

SELECT count(), countIf(a1 != repeat('x', mx % 100)), countIf(a2 != repeat('y', mn % 97)), countIf(a3 != (repeat('x', mx % 100), mx)),
    countIf(a4 != mx % 1000), countIf(a5 != (toUInt32(mn % 1000), mn))
FROM
(
    SELECT toUInt64(number % 10007) AS k, argMax(repeat('x', number % 100), number) AS a1, argMin(repeat('y', number % 97), number) AS a2,
        argAndMax(repeat('x', number % 100), number) AS a3, argMax(toUInt32(number % 1000), number) AS a4,
        argAndMin(toUInt32(number % 1000), number) AS a5, max(number) AS mx, min(number) AS mn
    FROM numbers(30021) GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 1;

-- The rank of a top-K reads the results of the states without destroying them.
SELECT arrayMap(x -> substring(x, 61), arraySort(groupArray(r)))
FROM (SELECT toUInt64(number % 10007) AS k, argMax(concat(repeat('x', 60), toString(number)), number) AS r
      FROM numbers_mt(30021) GROUP BY k ORDER BY r DESC LIMIT 3)
SETTINGS max_threads = 2, max_block_size = 1000, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1,
    group_by_two_level_threshold_bytes = 1;
