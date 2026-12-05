-- The key indexes of a `USING KEY` recursive CTE (of the candidates of a step and of the accumulated state)
-- are hash tables that grow while keys are added, so cover many distinct keys.

SET enable_analyzer = 1;
SET allow_experimental_keyed_recursive_cte = 1;

-- The key `k` is updated `k % 5` times, once per step.
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT number AS k, toUInt64(0) AS v FROM numbers(50000)
    UNION ALL
    SELECT k, v + 1 FROM t WHERE v < k % 5
)
SELECT count(), sum(v), countIf(v = k % 5) FROM t;

-- A composite key with a string, and two candidate rows for every key in every step:
-- the first one is superseded by the second one within the step.
WITH RECURSIVE t USING KEY (a, b) AS
(
    SELECT toString(number % 1000) AS a, number % 7 AS b, toUInt64(0) AS v FROM numbers(7000)
    UNION ALL
    SELECT a, b, arrayJoin([v + 2, v + 1]) FROM t WHERE v < 3
)
SELECT count(), uniqExact(a, b), sum(v), min(v), max(v) FROM t;

-- New keys appear at every step, so the index of the accumulated state grows across the steps.
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT number AS k FROM numbers(30)
    UNION ALL
    SELECT k + 30 FROM t WHERE k < 1500
)
SELECT count(), min(k), max(k), sum(k) FROM t;
