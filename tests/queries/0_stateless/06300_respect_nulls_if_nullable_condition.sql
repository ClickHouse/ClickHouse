-- A NULL condition excludes its row, as without RESPECT NULLS.
SELECT first_valueIf(x, c), first_valueIf(x, c) RESPECT NULLS, last_valueIf(x, c) RESPECT NULLS
FROM VALUES('x Nullable(Int32), c Nullable(UInt8)', (1, 1), (2, NULL));

-- A NULL value with a true condition is respected; a NULL value with a NULL condition is skipped.
SELECT first_valueIf(x, c) RESPECT NULLS, last_valueIf(x, c) RESPECT NULLS
FROM VALUES('x Nullable(Int32), c Nullable(UInt8)', (NULL, NULL), (NULL, 1), (3, 1), (4, NULL), (NULL, 0));

SELECT k, first_valueIf(x, c) RESPECT NULLS, last_valueIf(x, c) RESPECT NULLS
FROM
(
    SELECT number % 2 AS k, if(number < 2, NULL, number) AS x, if(number % 3 = 0, NULL, number > 1) AS c
    FROM numbers(10)
)
GROUP BY k
ORDER BY k;

SELECT first_valueIfMerge(s) RESPECT NULLS
FROM
(
    SELECT first_valueIfState(x, c) RESPECT NULLS AS s
    FROM VALUES('x Nullable(Int32), c Nullable(UInt8)', (NULL, NULL), (5, 1))
);
