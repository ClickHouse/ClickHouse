-- Tags: shard

-- A GLOBAL IN subquery inside a recursive CTE that itself contains an independent recursive CTE.
-- The inner recursive CTE's working table must not make the GLOBAL IN subquery look like it reads the outer
-- recursion, and the result must still be correct.

SET enable_analyzer = 1;

WITH RECURSIVE r AS
(
    SELECT toUInt64(0) AS i
    UNION ALL
    SELECT i + 1 FROM r
    WHERE i < 30 AND i IN
    (
        SELECT n
        FROM remote('127.0.0.{1,2}', view(SELECT number AS n FROM numbers(30)))
        WHERE n GLOBAL IN
        (
            WITH RECURSIVE c AS
            (
                SELECT toUInt64(0) AS k
                UNION ALL
                SELECT k + 1 FROM c WHERE k < 100
            )
            SELECT k FROM c
        )
    )
)
SELECT sum(i), count() FROM r
SETTINGS max_recursive_cte_evaluation_depth = 500;
