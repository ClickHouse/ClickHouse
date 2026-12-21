-- Merging many reservoir states must weight each state by its number of values.
DROP TABLE IF EXISTS daily;
CREATE TABLE daily (day UInt32, s50 AggregateFunction(quantile(0.5), Float64), s10 AggregateFunction(quantile(0.1), Float64)) ENGINE = Memory;
INSERT INTO daily SELECT intDiv(number, 100000) AS day, quantileState(0.5)(toFloat64(number)), quantileState(0.1)(toFloat64(number))
FROM numbers(64 * 100000) GROUP BY day ORDER BY day;
-- value / (n * 100000) is the true rank of the answer.
SELECT n, abs(quantileMerge(0.5)(s50) / (n * 100000) - 0.5) < 0.03, abs(quantileMerge(0.1)(s10) / (n * 100000) - 0.1) < 0.02
FROM daily ARRAY JOIN [16, 64] AS n WHERE day < n GROUP BY n ORDER BY n SETTINGS max_threads = 1;
-- Merging states that are themselves merges: 4 states merged in pairs.
SELECT abs(quantileMerge(0.5)(m) / 400000 - 0.5) < 0.03, abs(quantileMerge(0.1)(t) / 400000 - 0.1) < 0.02
FROM (SELECT intDiv(day, 2) AS g, quantileMergeState(0.5)(s50) AS m, quantileMergeState(0.1)(s10) AS t FROM daily WHERE day < 4 GROUP BY g)
SETTINGS max_threads = 1;
-- 64 states merged in groups of 4, then 4, then 4.
SELECT abs(quantileMerge(0.5)(m2) / 6400000 - 0.5) < 0.03, abs(quantileMerge(0.1)(t2) / 6400000 - 0.1) < 0.02
FROM
(
    SELECT intDiv(g, 4) AS g2, quantileMergeState(0.5)(m) AS m2, quantileMergeState(0.1)(t) AS t2
    FROM (SELECT intDiv(day, 4) AS g, quantileMergeState(0.5)(s50) AS m, quantileMergeState(0.1)(s10) AS t FROM daily GROUP BY g)
    GROUP BY g2
)
SETTINGS max_threads = 1;
-- Unequal states merged in pairs, sized so that merging the pairs could repeat the choices made inside the second pair:
-- batches 0, 1 hold half of the values and batches 2, 3 a quarter each, so the answers are 1, 2, 3.
SELECT quantilesMerge(0.4, 0.6, 0.9)(m)
FROM
(
    SELECT intDiv(batch, 2) AS g, quantilesMergeState(0.4, 0.6, 0.9)(s) AS m
    FROM
    (
        SELECT multiIf(number < 91032, 0, number < 200000, 1, number < 300000, 2, 3) AS batch, quantilesState(0.4, 0.6, 0.9)(batch) AS s
        FROM numbers(400000) GROUP BY batch ORDER BY batch
    )
    GROUP BY g ORDER BY g
)
SETTINGS max_threads = 1;
-- Three states, the last two merged first, sized so that both merges drew the same seed from one draw of each generator.
SELECT abs(quantileMerge(m) / 233999 - 0.5) < 0.03
FROM
(
    SELECT batch > 0 AS g, quantileMergeState(s) AS m
    FROM
    (
        SELECT multiIf(number < 76317, 0, number < 152634, 1, 2) AS batch, quantileState(number) AS s
        FROM numbers(233999) GROUP BY batch ORDER BY batch
    )
    GROUP BY g ORDER BY g
)
SETTINGS max_threads = 1;
-- Many merges of a small state into a much larger one, where most merges replace no sample.
SELECT abs(quantileMerge(0.05)(s) - 5000) < 2000, abs(quantileMerge(0.5)(s) - 14444) < 1500
FROM (SELECT quantileState(number) AS s1, quantileState(10000 + number) AS s2 FROM numbers(10000))
ARRAY JOIN [s1, s2] AS s, [100000, 900000] AS cnt
ARRAY JOIN range(cnt) AS r
SETTINGS max_threads = 1;
-- A full state merged into a smaller full one, and the reverse: a third of the values are 0.
SELECT quantilesMerge(0.2, 0.4)(s)
FROM (SELECT quantilesStateIf(0.2, 0.4)(0, number < 10000) AS s0, quantilesStateIf(0.2, 0.4)(1, number >= 10000) AS s1 FROM numbers(30000))
ARRAY JOIN [s0, s1] AS s
SETTINGS max_threads = 1;
SELECT quantilesMerge(0.2, 0.4)(s)
FROM (SELECT quantilesStateIf(0.2, 0.4)(0, number < 10000) AS s0, quantilesStateIf(0.2, 0.4)(1, number >= 10000) AS s1 FROM numbers(30000))
ARRAY JOIN [s1, s0] AS s
SETTINGS max_threads = 1;
-- A full state merged into one 1.5 times larger: 40% of the values are 0.
SELECT quantilesMerge(0.35, 0.45)(s)
FROM (SELECT quantilesStateIf(0.35, 0.45)(0, number < 10000) AS s0, quantilesStateIf(0.35, 0.45)(1, number >= 10000) AS s1 FROM numbers(25000))
ARRAY JOIN [s1, s0] AS s
SETTINGS max_threads = 1;
-- A full state merged with one 512 times larger, in both orders: the 16 or so samples of the smaller one survive.
SELECT quantilesMerge(0.5, 0.9997)(s)
FROM (SELECT quantilesStateIf(0.5, 0.9997)(1, number < 10000) AS s1, quantilesStateIf(0.5, 0.9997)(0, number >= 10000) AS s0 FROM numbers(5130000))
ARRAY JOIN [s1, s0] AS s
SETTINGS max_threads = 1;
SELECT quantilesMerge(0.5, 0.9997)(s)
FROM (SELECT quantilesStateIf(0.5, 0.9997)(1, number < 10000) AS s1, quantilesStateIf(0.5, 0.9997)(0, number >= 10000) AS s0 FROM numbers(5130000))
ARRAY JOIN [s0, s1] AS s
SETTINGS max_threads = 1;
-- Two states whose value counts add up past the UInt64 maximum weigh the same, in both orders.
SELECT finalizeAggregation((18446744073709551615 * (SELECT quantilesState(0.4, 0.6)(number * 0) FROM numbers(100000))) + (18446744073709551615 * (SELECT quantilesState(0.4, 0.6)(number * 0 + 1) FROM numbers(100000))));
SELECT finalizeAggregation((18446744073709551615 * (SELECT quantilesState(0.4, 0.6)(number * 0 + 1) FROM numbers(100000))) + (18446744073709551615 * (SELECT quantilesState(0.4, 0.6)(number * 0) FROM numbers(100000))));
DROP TABLE daily;
