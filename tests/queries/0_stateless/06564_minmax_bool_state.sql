DROP TABLE IF EXISTS minmax_bool_state;

CREATE TABLE minmax_bool_state ENGINE = MergeTree ORDER BY tuple() AS
WITH tuple([map('k', toBool(number))]) AS v
SELECT minState(v) AS lo, maxState(v) AS hi FROM numbers(1);

-- Merge a stored false with a fresh true. Ordering by field tag reverses both extrema.
SELECT toUInt8(tupleElement(minMerge(lo), 1)[1]['k']), toUInt8(tupleElement(maxMerge(hi), 1)[1]['k'])
FROM
(
    SELECT lo, hi FROM minmax_bool_state
    UNION ALL
    WITH tuple([map('k', toBool(number))]) AS v
    SELECT minState(v), maxState(v) FROM numbers(1, 1)
);

DROP TABLE minmax_bool_state;
