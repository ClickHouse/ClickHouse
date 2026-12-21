-- Store overlapping partial states on disk. A merge can add the first key
-- that no longer fits inline, or repeat keys in an already full state.
DROP TABLE IF EXISTS uniq_exact_parts;
CREATE TABLE uniq_exact_parts
(
    n UInt64,
    ids AggregateFunction(uniqExact, UInt64),
    names AggregateFunction(uniqExact, String)
)
ENGINE = TinyLog;

INSERT INTO uniq_exact_parts
SELECT n, uniqExactState(id), uniqExactState(toString(id))
FROM
(
    SELECT n, part, number % n + part AS id
    FROM numbers(32)
    CROSS JOIN (SELECT arrayJoin([toUInt64(1), 3, 4, 5, 7, 8, 9]) AS n)
    CROSS JOIN (SELECT number AS part FROM numbers(2))
)
GROUP BY n, part
SETTINGS optimize_injective_functions_inside_uniq = 0;

SELECT n, uniqExactMerge(ids), uniqExactMerge(names)
FROM uniq_exact_parts GROUP BY n ORDER BY n;

DROP TABLE uniq_exact_parts;

-- Preserve bit equality for signed zeros and repeated NaNs.
SELECT uniqExact(x) FROM
(
    SELECT arrayJoin([0., -0., nan, nan, 0., -0.]) AS x
)
SETTINGS optimize_uniq_exact_radix_partitioning = 0;

-- Probe a small set in both argument orders.
SELECT
    finalizeAggregation(intersectAggregations(uniqExactState(number % 4), uniqExactState(number % 11))),
    finalizeAggregation(intersectAggregations(uniqExactState(number % 11), uniqExactState(number % 4)))
FROM numbers(100);

-- Send new groups through the adaptive merge. Each group has ten distinct values.
SELECT count(), min(u), max(u)
FROM
(
    SELECT cityHash64(number % 4096) AS k, uniqExact(intDiv(number, 4096)) AS u
    FROM numbers_mt(40960)
    GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 0, max_threads = 4;

-- Zero has a separate slot. Insert it after eight keys, then add a ninth nonzero key.
SELECT uniqExactArray([toUInt64(1), 2, 3, 4, 5, 6, 7, 8, 0, 0]),
       uniqExactArray([toUInt64(1), 2, 3, 4, 5, 6, 7, 8, 0, 9, 0]);
