-- A function that takes an argument of type `Nothing`, here `arrayElement([], b)`, throws on any row. It runs only on the rows that
-- the conditions written before it pass, and none does.

-- The filter on both sides of the JOIN isn't made a part of the join condition, which no row meets.
SELECT count()
FROM (SELECT toUInt8(number) AS b FROM numbers(10)) AS t1
JOIN (SELECT toUInt8(number + 100) AS k, toUInt8(number) AS v FROM numbers(10)) AS t2 ON t1.b = t2.k
WHERE (t1.b + t2.v = 100)
    AND xor(t1.b = 4, __applyFilter('x', tuple(isNull(arrayElement([], t1.b)), t1.b))) = t2.v;

DROP TABLE IF EXISTS nothing_guard;
CREATE TABLE nothing_guard (b UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO nothing_guard VALUES (1), (3);

-- Without short-circuit evaluation, only a read step of its own keeps the function behind the guard `b = 2`.
SET short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 1;

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(isNull(arrayElement([], b)), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(and(arrayElement([], b), b), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(or(arrayElement([], b), b), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(xor(arrayElement([], b), b), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(assumeNotNull(arrayElement([], b)), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(__applyFilter('x', arrayElement([], b)), b)));

SELECT count() FROM nothing_guard
PREWHERE b = 2 AND xor(CAST(b AS UInt64) = 4, __applyFilter('x', tuple(__applyFilter(arrayElement([], b), b), b)));

DROP TABLE nothing_guard;
