-- The quantileExact family selects in place; check it against arraySort on states of many sizes and shapes.
-- arrayReduce adds the values in array order, so each state starts with the shape of its array.
-- Every query prints the number of mismatches, so the reference is all zeros.

SET max_threads = 1;

DROP TABLE IF EXISTS shapes_06314;
CREATE TABLE shapes_06314 (shape String, n UInt32, arr Array(UInt32)) ENGINE = Memory;

INSERT INTO shapes_06314
SELECT shape, n, arrayMap(i -> toUInt32(multiIf(
        shape = 'random', intHash32(i + n * 7919) % 100000,
        shape = 'sorted', i,
        shape = 'reversed', n - i,
        shape = 'nearly_sorted', i * 64 + intHash32(i) % 256,
        shape = 'runs', (i % intDiv(n + 3, 4)) * 4 + intDiv(i, intDiv(n + 3, 4)),
        shape = 'distinct7', intHash32(i + n) % 7,
        shape = 'mostly_zero', if(intHash32(i + n) % 10 < 8, 0, intHash32(i) % 100000),
        42)), range(n))
FROM (SELECT arrayJoin([5, 31, 32, 33, 100, 257, 601, 3000, 4096, 4097, 10000]) AS n)
ARRAY JOIN ['random', 'sorted', 'reversed', 'nearly_sorted', 'runs', 'distinct7', 'mostly_zero', 'constant'] AS shape;

SELECT 'rows', count(), sum(n) FROM shapes_06314;

-- Each level in its own state.
SELECT 'quantileExact', countIf(q != o) FROM
(
    SELECT
        [arrayReduce('quantileExact(0.001)', arr), arrayReduce('quantileExact(0.01)', arr), arrayReduce('quantileExact(0.1)', arr),
         arrayReduce('quantileExact(0.25)', arr), arrayReduce('quantileExact(0.5)', arr), arrayReduce('quantileExact(0.75)', arr),
         arrayReduce('quantileExact(0.9)', arr), arrayReduce('quantileExact(0.99)', arr), arrayReduce('quantileExact(0.999)', arr),
         arrayReduce('quantileExact(1)', arr), arrayReduce('medianExact', arr)] AS q,
        arraySort(arr) AS s,
        arrayMap(l -> s[if(l < 1, toUInt64(l * length(s)) + 1, length(s))], [0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999, 1, 0.5]) AS o
    FROM shapes_06314
);

-- All levels in one state: each selection starts where the previous one stopped.
SELECT 'quantilesExact', countIf(q != o) FROM
(
    SELECT
        arrayReduce('quantilesExact(0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999, 1)', arr) AS q,
        arraySort(arr) AS s,
        arrayMap(l -> s[if(l < 1, toUInt64(l * length(s)) + 1, length(s))], [0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999, 1]) AS o
    FROM shapes_06314
);

SELECT 'quantilesExactLow', countIf(q != o) FROM
(
    SELECT
        [arrayReduce('quantilesExactLow(0.01, 0.25, 0.5, 0.75, 0.99)', arr), [arrayReduce('quantileExactLow(0.5)', arr)]] AS q,
        arraySort(arr) AS s,
        [arrayMap(l -> s[if(l = 0.5, intDiv(length(s) - 1, 2), toUInt64(l * length(s))) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]),
         [s[intDiv(length(s) - 1, 2) + 1]]] AS o
    FROM shapes_06314
);

SELECT 'quantilesExactHigh', countIf(q != o) FROM
(
    SELECT
        [arrayReduce('quantilesExactHigh(0.01, 0.25, 0.5, 0.75, 0.99)', arr), [arrayReduce('quantileExactHigh(0.5)', arr)]] AS q,
        arraySort(arr) AS s,
        [arrayMap(l -> s[if(l = 0.5, intDiv(length(s), 2), toUInt64(l * length(s))) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]),
         [s[intDiv(length(s), 2) + 1]]] AS o
    FROM shapes_06314
);

-- Exclusive: h = level * (N + 1), interpolate between the ranks floor(h) and floor(h) + 1 with the weight h - floor(h).
-- Inclusive: r = level * (N - 1), interpolate between the ranks floor(r) + 1 and floor(r) + 2 with the weight r - floor(r).
SELECT 'quantilesExactExclusive', countIf(q != o) FROM
(
    SELECT
        [arrayReduce('quantilesExactExclusive(0.01, 0.25, 0.5, 0.99)', arr), [arrayReduce('quantileExactExclusive(0.25)', arr)]] AS q,
        arraySort(arr) AS s,
        length(s) AS N,
        arrayMap(h -> if(toUInt64(h) >= N, toFloat64(s[N]), if(toUInt64(h) < 1, toFloat64(s[1]),
            toFloat64(s[toUInt64(h)]) + (h - toUInt64(h)) * toFloat64(toInt128(s[toUInt64(h) + 1]) - toInt128(s[toUInt64(h)])))),
            arrayMap(l -> l * (N + 1), [0.01, 0.25, 0.5, 0.99, 0.25])) AS e,
        [arraySlice(e, 1, 4), [e[5]]] AS o
    FROM shapes_06314
);

SELECT 'quantilesExactInclusive', countIf(q != o) FROM
(
    SELECT
        [arrayReduce('quantilesExactInclusive(0.01, 0.25, 0.5, 0.99)', arr), [arrayReduce('quantileExactInclusive(0.25)', arr)]] AS q,
        arraySort(arr) AS s,
        length(s) AS N,
        arrayMap(r -> if(toUInt64(r) + 1 >= N, toFloat64(s[N]),
            toFloat64(s[toUInt64(r) + 1]) + (r - toUInt64(r)) * toFloat64(toInt128(s[toUInt64(r) + 2]) - toInt128(s[toUInt64(r) + 1]))),
            arrayMap(l -> l * (N - 1), [0.01, 0.25, 0.5, 0.99, 0.25])) AS e,
        [arraySlice(e, 1, 4), [e[5]]] AS o
    FROM shapes_06314
);

-- Other value types on three shapes.
SELECT 'types', countIf(q_i64 != o_i64), countIf(q_f64 != o_f64), countIf(q_d64 != o_d64), countIf(q_i128 != o_i128),
    countIf(q_u256 != o_u256), countIf(q_null != o_null), countIf(q_dt64 != o_dt64), countIf(e_f64 != oe_f64)
FROM
(
    SELECT
        arrayMap(x -> toInt64(x) - 50000, arr) AS a_i64,
        arrayMap(x -> toFloat64(x) / 8 - 1000, arr) AS a_f64,
        arrayMap(x -> toDecimal64(toInt64(x) - 50000, 3) / 7, arr) AS a_d64,
        arrayMap(x -> (toInt128(x) - 50000) * toInt128('1000000000000000000000'), arr) AS a_i128,
        arrayMap(x -> toUInt256(x) * toUInt256('1000000000000000000000000000000000000000'), arr) AS a_u256,
        arrayMap(x -> if(x % 5 = 0, NULL, x), arr) AS a_null,
        arrayMap(x -> fromUnixTimestamp64Milli(toInt64(1600000000000 + x * 1001), 'UTC'), arr) AS a_dt64,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_i64) AS q_i64,
        arrayMap(l -> arraySort(a_i64)[toUInt64(l * length(a_i64)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_i64,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_f64) AS q_f64,
        arrayMap(l -> arraySort(a_f64)[toUInt64(l * length(a_f64)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_f64,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_d64) AS q_d64,
        arrayMap(l -> arraySort(a_d64)[toUInt64(l * length(a_d64)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_d64,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_i128) AS q_i128,
        arrayMap(l -> arraySort(a_i128)[toUInt64(l * length(a_i128)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_i128,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_u256) AS q_u256,
        arrayMap(l -> arraySort(a_u256)[toUInt64(l * length(a_u256)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_u256,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_null) AS q_null,
        arraySort(arrayFilter(x -> x IS NOT NULL, a_null)) AS s_null,
        arrayMap(l -> s_null[toUInt64(l * length(s_null)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_null,
        arrayReduce('quantilesExact(0.01, 0.25, 0.5, 0.75, 0.99)', a_dt64) AS q_dt64,
        arrayMap(l -> arraySort(a_dt64)[toUInt64(l * length(a_dt64)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o_dt64,
        arrayReduce('quantilesExactInclusive(0.01, 0.25, 0.5, 0.99)', a_f64) AS e_f64,
        arraySort(a_f64) AS s_f64,
        arrayMap(r -> if(toUInt64(r) + 1 >= n, s_f64[n],
            s_f64[toUInt64(r) + 1] + (r - toUInt64(r)) * (s_f64[toUInt64(r) + 2] - s_f64[toUInt64(r) + 1])),
            arrayMap(l -> l * (n - 1), [0.01, 0.25, 0.5, 0.99])) AS oe_f64
    FROM shapes_06314
    WHERE shape IN ('random', 'distinct7', 'reversed')
);

-- States built from two halves and merged: the merged state is the first half followed by the second.
SELECT 'merge', countIf(q != o) FROM
(
    SELECT
        arrayReduce('quantilesExactMerge(0.01, 0.25, 0.5, 0.75, 0.99)', [
            arrayReduce('quantilesExactState(0.01, 0.25, 0.5, 0.75, 0.99)', arraySlice(arr, 1, intDiv(n, 2))),
            arrayReduce('quantilesExactState(0.01, 0.25, 0.5, 0.75, 0.99)', arraySlice(arr, intDiv(n, 2) + 1))]) AS q,
        arraySort(arr) AS s,
        arrayMap(l -> s[toUInt64(l * length(s)) + 1], [0.01, 0.25, 0.5, 0.75, 0.99]) AS o
    FROM shapes_06314
);

-- GROUP BY over the same values.
SELECT 'group_by', countIf(q != o) FROM
(
    SELECT g.q AS q, arrayMap(l -> s[toUInt64(l * length(s)) + 1], [0.01, 0.5, 0.99]) AS o
    FROM
    (
        SELECT shape, n, quantilesExact(0.01, 0.5, 0.99)(x) AS q
        FROM (SELECT shape, n, x FROM shapes_06314 ARRAY JOIN arr AS x)
        GROUP BY shape, n
    ) AS g
    INNER JOIN (SELECT shape, n, arraySort(arr) AS s FROM shapes_06314) AS t ON g.shape = t.shape AND g.n = t.n
);

-- A running frame keeps one state: each row appends a value to the state the previous row left partitioned.
SELECT 'running_frame', p_size, countIf(q != o) FROM
(
    SELECT p_size, q, arrayMap(l -> s[toUInt64(l * length(s)) + 1], [0.05, 0.5, 0.99]) AS o
    FROM
    (
        SELECT p_size,
            [quantileExact(0.05)(v) OVER w, quantileExact(0.5)(v) OVER w, quantileExact(0.99)(v) OVER w] AS q,
            arraySort(groupArray(v) OVER w) AS s
        FROM (SELECT p_size, number AS i, intDiv(number, p_size) AS p, intHash32(number) % 1000 AS v FROM numbers(3000)
              ARRAY JOIN [40, 300] AS p_size)
        WINDOW w AS (PARTITION BY p_size, p ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
)
GROUP BY p_size ORDER BY p_size;

-- A sliding frame of 101 rows over a sawtooth and over a nearly sorted series.
SELECT 'sliding_frame', series, countIf(q != o) FROM
(
    SELECT series, q, arrayMap(l -> s[toUInt64(l * length(s)) + 1], [0.25, 0.5, 0.75]) AS o
    FROM
    (
        SELECT series,
            quantilesExact(0.25, 0.5, 0.75)(v) OVER w AS q,
            arraySort(groupArray(v) OVER w) AS s
        FROM
        (
            SELECT series, number AS i,
                if(series = 'sawtooth', (number * 7919) % 100000, number * 64 + intHash32(number) % 256) AS v
            FROM numbers(1000) ARRAY JOIN ['sawtooth', 'nearly_sorted'] AS series
        )
        WINDOW w AS (PARTITION BY series ORDER BY i ROWS BETWEEN 100 PRECEDING AND CURRENT ROW)
    )
)
GROUP BY series ORDER BY series;

-- A few literal results.
SELECT quantilesExact(0, 0.1, 0.5, 0.9, 1)(number) FROM numbers(1001);
SELECT medianExact(x), quantileExactLow(0.5)(x), quantileExactHigh(0.5)(x) FROM (SELECT arrayJoin([7, 1, 5, 3, 9, 2]) AS x);
SELECT quantilesExactExclusive(0.25, 0.5, 0.75)(x), quantilesExactInclusive(0.25, 0.5, 0.75)(x) FROM (SELECT arrayJoin([7, 1, 5, 3, 9, 2]) AS x);

DROP TABLE shapes_06314;
