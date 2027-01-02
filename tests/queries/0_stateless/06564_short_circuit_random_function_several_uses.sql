-- A random expression is executed once for a row, also when it is used under several conditions.
SET short_circuit_function_evaluation = 'enable', optimize_multiif_to_if = 0;

SELECT 'two if', countIf(a != b AND a != 0 AND b != 0) FROM
(
    WITH arrayShuffle([number, number + 1]) AS s
    SELECT if(number != 7, s[1], 0) AS a, if(number != 8, s[1], 0) AS b FROM numbers(1000)
);

SELECT 'nested if', countIf(x != number) FROM
(
    WITH arrayShuffle([number, number + 1]) AS s
    SELECT number, if(number != 7, if(s[1] = number, s[1], number), number) AS x FROM numbers(1000)
);

SELECT 'multiIf', countIf(x NOT IN (0, number)) FROM
(
    WITH arrayRandomSample([number, number + 1], 1)[1] AS pick
    SELECT number, CASE WHEN number = 7 THEN 0 WHEN pick = number THEN pick ELSE 0 END AS x FROM numbers(1000)
);

SELECT 'and', countIf(x) FROM
(
    WITH arrayShuffle([number, number + 1]) AS s
    SELECT number != 7 AND s[1] = number AND s[1] != number AS x FROM numbers(1000)
);

SELECT 'where', count() FROM
(
    WITH arrayShuffle([number, number + 1]) AS s
    SELECT number FROM numbers(1000) WHERE if(number != 7, s[1] = number AND s[1] != number, 0)
);

SELECT 'lambda', countIf(a != b AND a != 0 AND b != 0) FROM
(
    WITH arrayMap(x -> rand(x), [number, number + 1]) AS s
    SELECT if(number != 7, s[1], 0) AS a, if(number != 8, s[1], 0) AS b FROM numbers(1000)
);

SELECT 'array join', countIf(a != b AND a > 2 AND b > 2) FROM
(
    WITH arrayShuffle([number, number + 1]) AS s
    SELECT arrayJoin([1, 2]) AS j, if(number != 7, s[1], j) AS a, if(number != 8, s[1], j) AS b FROM numbers(1000)
);

SELECT 'nullable', countIf(a != b) FROM
(
    WITH arrayShuffle([toNullable(toLowCardinality(toString(number))), 'x'])[1] AS s
    SELECT if(number != 7, s, NULL) AS a, if(number != 8, s, NULL) AS b FROM numbers(1000)
);

SELECT 'aggregate states', countIf(a != b AND notEmpty(b)) FROM
(
    WITH arrayMap(x -> initializeAggregation('sumState', rand(x)), [number, number + 1]) AS s
    SELECT
        arraySort(arrayMap(x -> finalizeAggregation(x), multiIf(number % 4 = 0, s, number % 4 = 1, arrayReverse(s), number % 4 = 2, s, arrayReverse(s)))) AS a,
        if(number != 8, arraySort(arrayMap(x -> finalizeAggregation(x), s)), []) AS b
    FROM numbers(1000)
);

-- The rows that no condition selects are not executed.
SELECT 'exception', countIf(a != b AND a != 0 AND b != 0) FROM
(
    WITH arrayShuffle([intDiv(1000, number), number + 1000])[1] AS s
    SELECT if(number != 0, s, 0) AS a, if(number > 0, s, 0) AS b FROM numbers(1000)
);

SELECT 'force_enable', countIf(a != b AND a != 0 AND b != 0) FROM
(
    WITH rand() AS s
    SELECT if(number != 7, s, 0) AS a, if(number != 8, s, 0) AS b FROM numbers(1000)
)
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- With a seed the value also depends on the rows before, so a condition that selects all rows gives the values of a use without a condition.
SELECT 'seed', countIf(b != arrayShuffle([number, number + 1], 42::UInt16)[1]) + (sum(a) = 0) FROM
(
    WITH arrayShuffle([number, number + 1], 42) AS s
    SELECT number, if(number % 3 = 0, s[1], 0) AS a, if(number >= 0, s[1], 0) AS b FROM numbers(1000)
);

-- A function that describes the block is executed for all rows that the condition selects.
SELECT 'block', uniqExact(b1), uniqExact(b2), uniqExact(b3), sum(a1 + a2 + a3) > 0 FROM
(
    WITH
        blockSerializedSize(arrayShuffle([number])) AS s1,
        arrayMap(x -> blockSerializedSize(x), [number])[1] AS s2,
        lowCardinalityIndices(toLowCardinality(toString(arrayShuffle([number])[1]))) AS s3
    SELECT
        if(number = 3, s1, 0) AS a1, if(number >= 0, s1, 0) AS b1,
        if(number = 3, s2, 0) AS a2, if(number >= 0, s2, 0) AS b2,
        if(number = 3, s3, 0) AS a3, if(number >= 0, s3, 0) AS b3
    FROM numbers(4)
);
