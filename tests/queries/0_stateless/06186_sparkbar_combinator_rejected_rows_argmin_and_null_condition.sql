-- A row rejected by the nested `-If` still sets the key of `-ArgMin` / `-ArgMax`: merging partial states must keep it.
SELECT concat('[', sumIfArgMinSparkbar(2, 0, 1)(x, v, c, k), ']')
FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 1, 1, 1), (0, 3, 0, 0), (1, 2, 1, 0));

SELECT concat('[', sumIfArgMinSparkbarMerge(2, 0, 1)(s), ']')
FROM
(
    SELECT sumIfArgMinSparkbarState(2, 0, 1)(x, v, c, k) AS s
    FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 1, 1, 1), (0, 3, 0, 0), (1, 2, 1, 0))
    GROUP BY k
);

-- The same through serialized states: each part holds the state of one group.
DROP TABLE IF EXISTS t_sparkbar_rejected;
CREATE TABLE t_sparkbar_rejected (s AggregateFunction(sumIfArgMinSparkbar(2, 0, 1), UInt64, UInt8, UInt8, UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_sparkbar_rejected SELECT sumIfArgMinSparkbarState(2, 0, 1)(x, v, c, k) FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 1, 1, 1));
INSERT INTO t_sparkbar_rejected SELECT sumIfArgMinSparkbarState(2, 0, 1)(x, v, c, k) FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 3, 0, 0), (1, 2, 1, 0));
SELECT concat('[', sumIfArgMinSparkbarMerge(2, 0, 1)(s), ']') FROM t_sparkbar_rejected;
DROP TABLE t_sparkbar_rejected;

SELECT concat('[', sumIfArgMaxSparkbar(2, 0, 1)(x, v, c, k), ']')
FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 1, 1, 0), (0, 3, 0, 1), (1, 2, 1, 1));

SELECT concat('[', sumIfArgMaxSparkbarMerge(2, 0, 1)(s), ']')
FROM
(
    SELECT sumIfArgMaxSparkbarState(2, 0, 1)(x, v, c, k) AS s
    FROM values('x UInt64, v UInt8, c UInt8, k UInt8', (0, 1, 1, 0), (0, 3, 0, 1), (1, 2, 1, 1))
    GROUP BY k
);

-- A bucket that only received rejected rows is still not rendered.
SELECT concat('[', groupBitAndIfSparkbarMerge(2, 0, 1)(s), ']')
FROM
(
    SELECT groupBitAndIfSparkbarState(2, 0, 1)(x, v, c) AS s
    FROM values('x UInt64, v UInt8, c UInt8', (0, 1, 0), (1, 2, 1))
    GROUP BY x
);

-- A bare `NULL` condition of a nested `-If` rejects every row.
SELECT concat('[', anyRespectNullsIfSparkbar(2, 0, 1)(number, number + 1, NULL), ']') FROM numbers(2);
SELECT concat('[', sumIfSparkbar(2, 0, 1)(number, number + 1, NULL), ']') FROM numbers(2);
SELECT concat('[', anyRespectNullsIfSparkbar(2, 0, 1)(number, number + 1, NULL), ']') FROM numbers(2) GROUP BY number % 2 ORDER BY 1;
