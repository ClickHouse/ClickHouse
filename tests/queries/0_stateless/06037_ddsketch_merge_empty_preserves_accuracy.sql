-- Merging a non-empty DDSketch with an empty sketch of a coarser accuracy must not coarsen the result,
-- and merging into an empty coarser accumulator must preserve the finer sketch's mapping.

-- Non-empty fine (0.001) merged with empty coarse (0.05) in both orders
SELECT max(abs(q - x) / x) <= 0.001 * (1 + 1e-9)
FROM
(
    SELECT x, arrayReduce('quantileDDMerge(0.001)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.001), Float64), [h_fine, h_empty_coarse])) AS q
    FROM
    (
        SELECT x, hex(quantileDDState(0.001)(x)) AS h_fine, hex(quantileDDStateIf(0.05)(x, 0)) AS h_empty_coarse
        FROM (SELECT exp(-10 + number * 0.2) AS x FROM numbers(100)) GROUP BY x
    )
);

SELECT max(abs(q - x) / x) <= 0.001 * (1 + 1e-9)
FROM
(
    SELECT x, arrayReduce('quantileDDMerge(0.001)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.001), Float64), [h_empty_coarse, h_fine])) AS q
    FROM
    (
        SELECT x, hex(quantileDDState(0.001)(x)) AS h_fine, hex(quantileDDStateIf(0.05)(x, 0)) AS h_empty_coarse
        FROM (SELECT exp(-10 + number * 0.2) AS x FROM numbers(100)) GROUP BY x
    )
);

-- Single fine (0.001) sketch merged into an empty coarser (0.05) accumulator keeps 0.001 accuracy,
-- both when finalized directly and when serialized as a merged state
SELECT max(abs(q - x) / x) <= 0.001 * (1 + 1e-9), max(abs(s - x) / x) <= 0.001 * (1 + 1e-9)
FROM
(
    SELECT x,
        quantileDDMerge(0.05)(state) AS q,
        finalizeAggregation(unhex(hex(quantileDDMergeState(0.05)(state)))::AggregateFunction(quantileDD(0.05), Float64)) AS s
    FROM
    (
        SELECT x, unhex(hex(quantileDDState(0.001)(x)))::AggregateFunction(quantileDD(0.05), Float64) AS state
        FROM (SELECT exp(-10 + number * 0.2) AS x FROM numbers(100)) GROUP BY x
    )
    GROUP BY x
);

-- Single coarse (0.05) sketch merged into an empty finer (0.001) accumulator keeps its value
SELECT max(abs(q - x) / x) <= 0.05 * (1 + 1e-9)
FROM
(
    SELECT x, quantileDDMerge(0.001)(state) AS q
    FROM
    (
        SELECT x, unhex(hex(quantileDDState(0.05)(x)))::AggregateFunction(quantileDD(0.001), Float64) AS state
        FROM (SELECT exp(-10 + number * 0.2) AS x FROM numbers(100)) GROUP BY x
    )
    GROUP BY x
);

-- Merging two empty sketches of different accuracies stays empty (NaN)
SELECT isNaN(arrayReduce('quantileDDMerge(0.05)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.05), Float64), [
    hex(quantileDDStateIf(0.001)(1.0, 0)),
    hex(quantileDDStateIf(0.05)(1.0, 0))])));

-- Merging two non-empty sketches of different accuracies still remaps to the coarser accuracy
SELECT max(abs(q - x) / x) > 0.01, max(abs(q - x) / x) < 0.06
FROM
(
    SELECT x, arrayReduce('quantileDDMerge(0.001, 1)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.001, 1), Float64), [h_fine, h_coarse])) AS q
    FROM
    (
        SELECT x, hex(quantileDDState(0.001, 1)(x)) AS h_fine, hex(quantileDDState(0.05, 1)(0.0)) AS h_coarse
        FROM (SELECT exp(-10 + number * 0.2) AS x FROM numbers(100)) GROUP BY x
    )
);
