-- A LATERAL subquery without GROUP BY must return the same -State aggregate states over Nullable arguments as the
-- subquery itself, also for the restored row of an outer row with an empty input (issue #139688).

SET force_primary_key_reverse_order = 0;
SET allow_experimental_lateral_join = 1;

SELECT '-- the queries from the issue';
SELECT o.k, sumMerge(s.st)
FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS o
JOIN LATERAL (
    SELECT sumState(toNullable(toInt64(42))) AS st
    FROM (SELECT 1 AS a) AS i
    WHERE i.a = o.k
) AS s ON true
GROUP BY o.k
ORDER BY o.k;

SELECT o.k, minMerge(s.st)
FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS o
JOIN LATERAL (
    SELECT minState(toNullable('hello')) AS st
    FROM (SELECT 1 AS a) AS i
    WHERE i.a = o.k
) AS s ON true
GROUP BY o.k
ORDER BY o.k;

DROP TABLE IF EXISTS outer_keys;
DROP TABLE IF EXISTS inner_rows;

CREATE TABLE outer_keys (k UInt32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE inner_rows (k UInt32, n Nullable(Int64), f Nullable(Float64), s Nullable(String), lc LowCardinality(Nullable(String)))
ENGINE = MergeTree ORDER BY k;

INSERT INTO outer_keys VALUES (1), (2), (3);
INSERT INTO inner_rows VALUES (1, 42, 1.5, 'hello', 'hello'), (1, NULL, NULL, NULL, NULL), (2, NULL, NULL, NULL, NULL);

SELECT '-- finalized states, LEFT JOIN LATERAL';
SELECT o.k, agg.*
FROM outer_keys AS o
LEFT JOIN LATERAL (
    SELECT
        finalizeAggregation(sumState(n)),
        finalizeAggregation(minState(s)),
        finalizeAggregation(minState(lc)),
        finalizeAggregation(avgState(f)),
        finalizeAggregation(countState(n)),
        finalizeAggregation(uniqExactState(s)),
        finalizeAggregation(groupArrayState(s)),
        finalizeAggregation(argMaxState(s, n)),
        finalizeAggregation(sumIfState(n, n > 0)),
        finalizeAggregation(sumStateOrNull(n)),
        sumSimpleState(n),
        hex(toString(sumState(n))),
        hex(toString(minState(s))),
        hex(toString(avgState(f)))
    FROM inner_rows AS i WHERE i.k = o.k
) AS agg ON true
ORDER BY o.k;

SELECT '-- the same states without LATERAL';
SELECT k,
    finalizeAggregation(sumState(n)),
    finalizeAggregation(minState(s)),
    finalizeAggregation(minState(lc)),
    finalizeAggregation(avgState(f)),
    finalizeAggregation(countState(n)),
    finalizeAggregation(uniqExactState(s)),
    finalizeAggregation(groupArrayState(s)),
    finalizeAggregation(argMaxState(s, n)),
    finalizeAggregation(sumIfState(n, n > 0)),
    finalizeAggregation(sumStateOrNull(n)),
    sumSimpleState(n),
    hex(toString(sumState(n))),
    hex(toString(minState(s))),
    hex(toString(avgState(f)))
FROM inner_rows GROUP BY k ORDER BY k;
SELECT 3,
    finalizeAggregation(sumState(n)),
    finalizeAggregation(minState(s)),
    finalizeAggregation(minState(lc)),
    finalizeAggregation(avgState(f)),
    finalizeAggregation(countState(n)),
    finalizeAggregation(uniqExactState(s)),
    finalizeAggregation(groupArrayState(s)),
    finalizeAggregation(argMaxState(s, n)),
    finalizeAggregation(sumIfState(n, n > 0)),
    finalizeAggregation(sumStateOrNull(n)),
    sumSimpleState(n),
    hex(toString(sumState(n))),
    hex(toString(minState(s))),
    hex(toString(avgState(f)))
FROM inner_rows WHERE k = 3;

SELECT '-- -Merge over the LATERAL states';
SELECT o.k, sumMerge(agg.st), minMerge(agg.st2), avgMerge(agg.st3)
FROM outer_keys AS o
LEFT JOIN LATERAL (
    SELECT sumState(n) AS st, minState(s) AS st2, avgState(f) AS st3
    FROM inner_rows AS i WHERE i.k = o.k
) AS agg ON true
GROUP BY o.k
ORDER BY o.k;

SELECT '-- INNER JOIN LATERAL';
SELECT o.k, sumMerge(agg.st)
FROM outer_keys AS o
INNER JOIN LATERAL (
    SELECT sumState(n) AS st
    FROM inner_rows AS i WHERE i.k = o.k
) AS agg ON true
GROUP BY o.k
ORDER BY o.k;

SELECT '-- Tuple result over Nullable arguments';
SELECT o.k, agg.r
FROM outer_keys AS o
LEFT JOIN LATERAL (
    SELECT argAndMax(s, n) AS r
    FROM inner_rows AS i WHERE i.k = o.k
) AS agg ON true
ORDER BY o.k;

SELECT '-- the same without LATERAL';
SELECT k, argAndMax(s, n) FROM inner_rows GROUP BY k ORDER BY k;
SELECT 3, argAndMax(s, n) FROM inner_rows WHERE k = 3;

DROP TABLE outer_keys;
DROP TABLE inner_rows;
