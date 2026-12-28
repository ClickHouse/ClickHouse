-- `groupArraySorted` as a window function over a growing frame must keep the N smallest values of the frame.
-- Each row is compared with the result of `arraySort` over the same frame.

SELECT 'numbers';
SELECT n, x, res, res = arraySlice(arraySort(frame), 1, 3) AS ok
FROM
(
    SELECT number AS n, (number * 7) % 11 AS x,
        groupArraySorted(3)(x) OVER w AS res,
        groupArray(x) OVER w AS frame
    FROM numbers(11)
    WINDOW w AS (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
ORDER BY n;

SELECT 'decreasing';
SELECT n, groupArraySorted(2)(10 - n) OVER (ORDER BY n) AS res
FROM (SELECT number AS n FROM numbers(5))
ORDER BY n;

SELECT 'strings';
SELECT n, res, res = arraySlice(arraySort(frame), 1, 3) AS ok
FROM
(
    SELECT number AS n, toString((number * 7) % 11) AS x,
        groupArraySorted(3)(x) OVER w AS res,
        groupArray(x) OVER w AS frame
    FROM numbers(11)
    WINDOW w AS (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
ORDER BY n;

SELECT 'nan';
SELECT n, groupArraySorted(2)(x) OVER (ORDER BY n) AS res
FROM (SELECT number AS n, [3., nan, 1., nan, 2.][number + 1] AS x FROM numbers(5))
ORDER BY n;

SELECT 'partitions';
SELECT p, n, groupArraySorted(2)(x) OVER (PARTITION BY p ORDER BY n) AS res
FROM (SELECT number % 2 AS p, number AS n, (number * 5) % 7 AS x FROM numbers(10))
ORDER BY p, n;
