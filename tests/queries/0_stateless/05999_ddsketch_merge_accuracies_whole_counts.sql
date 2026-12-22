-- Merging sketches of different accuracies remaps the finer one onto the coarser mapping, and it must keep whole counts.
-- Fractional pieces of a bin do not add up exactly: after a few remaps a single value has a count slightly below 1,
-- or a sum of bins is slightly above a whole rank, and the result is `-0` or a neighbouring value.
-- Each coarser sketch holds a single 0 so that every merge is non-empty and performs remapping without changing positive/negative bins.
-- The error bound below is the accuracy 0.3 of the last mapping plus half a bin of each finer one: 0.53 at worst

-- A single value merged with non-empty sketches of progressively lower accuracy
SELECT q > 0, abs(q - 445) / 445 < 0.6 FROM (
    SELECT arrayReduce('quantileDDMerge(0.01, 1)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.01, 1), Float64), [
        hex(quantileDDState(0.01, 1)(445.0)),
        hex(quantileDDState(0.05, 1)(0.0)),
        hex(quantileDDState(0.1, 1)(0.0)),
        hex(quantileDDState(0.3, 1)(0.0))])) AS q);

-- The same for many values
SELECT count(), countIf(NOT (q > 0)), max(abs(q - x) / x) < 0.6
FROM
(
    SELECT x, arrayReduce('quantileDDMerge(0.01, 1)', arrayMap(h -> unhex(h)::AggregateFunction(quantileDD(0.01, 1), Float64), [h1, h2, h3, h4])) AS q
    FROM
    (
        SELECT x, hex(quantileDDState(0.01, 1)(x)) AS h1, hex(quantileDDState(0.05, 1)(0.0)) AS h2, hex(quantileDDState(0.1, 1)(0.0)) AS h3, hex(quantileDDState(0.3, 1)(0.0)) AS h4
        FROM (SELECT exp(-20 + number * 0.039) AS x FROM numbers(1000)) GROUP BY x
    )
);

-- Two values plus three zeros (5 values total, ranks 0..4): the minimum and the maximum of the two values
-- must stay distinct, both in the merged sketch (`q`) and in its serialized state (`s`)
SELECT 'opposite signs', count(), countIf(NOT (q[1] < 0 AND q[2] > 0 AND s[1] < 0 AND s[2] > 0)), max(abs(q[1] + x) / x) < 0.6, max(abs(q[2] - x) / x) < 0.6
FROM
(
    SELECT x,
        arrayMap(h -> unhex(h)::AggregateFunction(quantilesDD(0.01, 0, 1), Float64), [h1, h2, h3, h4]) AS states,
        arrayReduce('quantilesDDMerge(0.01, 0, 1)', states) AS q,
        finalizeAggregation(unhex(hex(arrayReduce('quantilesDDMergeState(0.01, 0, 1)', states)))::AggregateFunction(quantilesDD(0.01, 0, 1), Float64)) AS s
    FROM
    (
        SELECT x,
            hex(quantilesDDState(0.01, 0, 1)(v)) AS h1,
            hex(quantilesDDStateIf(0.05, 0, 1)(0.0, v > 0)) AS h2,
            hex(quantilesDDStateIf(0.1, 0, 1)(0.0, v > 0)) AS h3,
            hex(quantilesDDStateIf(0.3, 0, 1)(0.0, v > 0)) AS h4
        FROM (SELECT x, arrayJoin([x, -x]) AS v FROM (SELECT exp(-20 + number * 0.039) AS x FROM numbers(1000))) GROUP BY x
    )
);
SELECT 'positive', count(), countIf(NOT (q[1] < 10 * x AND q[2] > 100 * x AND s[1] < 10 * x AND s[2] > 100 * x)), max(abs(q[1] - x) / x) < 0.6, max(abs(q[2] - 1000 * x) / (1000 * x)) < 0.6
FROM
(
    SELECT x,
        arrayMap(h -> unhex(h)::AggregateFunction(quantilesDD(0.01, 0.75, 1), Float64), [h1, h2, h3, h4]) AS states,
        arrayReduce('quantilesDDMerge(0.01, 0.75, 1)', states) AS q,
        finalizeAggregation(unhex(hex(arrayReduce('quantilesDDMergeState(0.01, 0.75, 1)', states)))::AggregateFunction(quantilesDD(0.01, 0.75, 1), Float64)) AS s
    FROM
    (
        SELECT x,
            hex(quantilesDDState(0.01, 0.75, 1)(v)) AS h1,
            hex(quantilesDDStateIf(0.05, 0.75, 1)(0.0, v = x)) AS h2,
            hex(quantilesDDStateIf(0.1, 0.75, 1)(0.0, v = x)) AS h3,
            hex(quantilesDDStateIf(0.3, 0.75, 1)(0.0, v = x)) AS h4
        FROM (SELECT x, arrayJoin([x, 1000 * x]) AS v FROM (SELECT exp(-20 + number * 0.039) AS x FROM numbers(1000))) GROUP BY x
    )
);
SELECT 'negative', count(), countIf(NOT (q[1] < -100 * x AND q[2] > -10 * x AND s[1] < -100 * x AND s[2] > -10 * x)), max(abs(q[1] + 1000 * x) / (1000 * x)) < 0.6, max(abs(q[2] + x) / x) < 0.6
FROM
(
    SELECT x,
        arrayMap(h -> unhex(h)::AggregateFunction(quantilesDD(0.01, 0, 0.25), Float64), [h1, h2, h3, h4]) AS states,
        arrayReduce('quantilesDDMerge(0.01, 0, 0.25)', states) AS q,
        finalizeAggregation(unhex(hex(arrayReduce('quantilesDDMergeState(0.01, 0, 0.25)', states)))::AggregateFunction(quantilesDD(0.01, 0, 0.25), Float64)) AS s
    FROM
    (
        SELECT x,
            hex(quantilesDDState(0.01, 0, 0.25)(v)) AS h1,
            hex(quantilesDDStateIf(0.05, 0, 0.25)(0.0, v = -x)) AS h2,
            hex(quantilesDDStateIf(0.1, 0, 0.25)(0.0, v = -x)) AS h3,
            hex(quantilesDDStateIf(0.3, 0, 0.25)(0.0, v = -x)) AS h4
        FROM (SELECT x, arrayJoin([-x, -1000 * x]) AS v FROM (SELECT exp(-20 + number * 0.039) AS x FROM numbers(1000))) GROUP BY x
    )
);

-- Bins with many values are split in proportion and the total does not change: 1022 positive values in bins far apart
-- plus 3 zeros (1025 total, count - 1 = 1024 so k / 1024 levels are exact), so a result one value off is far outside the bound
SELECT arrayMap((q, rank) -> abs(q - exp(2 * intDiv(rank, 34) - 30)) / exp(2 * intDiv(rank, 34) - 30) < 0.6, quantiles, [0, 256, 512, 748, 1021])
FROM
(
    SELECT arrayReduce('quantilesDDMerge(0.01, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1)', arrayMap(h -> unhex(h)::AggregateFunction(quantilesDD(0.01, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1), Float64), [h1, h2, h3, h4])) AS quantiles
    FROM
    (
        SELECT
            hex(quantilesDDState(0.01, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1)(exp(2 * intDiv(number, 34) - 30))) AS h1,
            hex(quantilesDDStateIf(0.05, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1)(0.0, number = 0)) AS h2,
            hex(quantilesDDStateIf(0.1, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1)(0.0, number = 0)) AS h3,
            hex(quantilesDDStateIf(0.3, 0.0029296875, 0.2529296875, 0.5029296875, 0.7333984375, 1)(0.0, number = 0)) AS h4
        FROM numbers(1022)
    )
);

-- A state written by a version that lost a part of the count when remapping: its only bin has a count of 0.028.
-- The result is the value of that bin, not `-0` from the empty negative store
SELECT round(finalizeAggregation(unhex('02F31ACA6B28AFF13F0000000000000000010C010D02E81270A6EFFE9C3F030C00FEFFFFFF0F02040000000000000000')::AggregateFunction(quantileDD(0.01), Float64)), 6);
