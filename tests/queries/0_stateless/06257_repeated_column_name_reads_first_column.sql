-- The subquery returns two columns `k` with different values. A reference to `k` reads the first of them,
-- also in an expression of a filter or of a join key that is evaluated beside the column itself.

SELECT k FROM (SELECT number AS k, * FROM (SELECT number, number + 10 AS k FROM numbers(3))) WHERE k >= 10 ORDER BY k;
SELECT k FROM (SELECT number AS k, * FROM (SELECT number, number + 10 AS k FROM numbers(3))) WHERE k < 2 ORDER BY k;

SELECT t1.k, t2.k
FROM (SELECT number + 10 AS k FROM numbers(3)) AS t1
JOIN (SELECT number AS k, * FROM (SELECT number, number + 10 AS k FROM numbers(3))) AS t2 ON t2.k + 0 = t1.k
ORDER BY t1.k;

SELECT t1.k, t2.k
FROM (SELECT number AS k FROM numbers(3)) AS t1
JOIN (SELECT number AS k, * FROM (SELECT number, number + 10 AS k FROM numbers(3))) AS t2 ON t2.k + 0 = t1.k
ORDER BY t1.k;
