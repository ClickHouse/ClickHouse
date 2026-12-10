-- Tags: shard

-- A GLOBAL IN or GLOBAL JOIN subquery that reads a recursive CTE must see the CTE's rows of the
-- current step. Its result used to be reused from the first step, and the recursion ran until
-- max_recursive_cte_evaluation_depth.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS numbers_for_recursive_cte;
CREATE TABLE numbers_for_recursive_cte (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO numbers_for_recursive_cte SELECT number FROM numbers(10);

WITH RECURSIVE r AS
(
    SELECT toUInt64(0) AS i
    UNION ALL
    SELECT n + 1 FROM remote('127.0.0.{1,2}', currentDatabase(), numbers_for_recursive_cte)
    WHERE n GLOBAL IN (SELECT i FROM r) AND n < 5
)
SELECT DISTINCT i FROM r ORDER BY i
SETTINGS max_recursive_cte_evaluation_depth = 20;

WITH RECURSIVE r AS
(
    SELECT toUInt64(0) AS i
    UNION ALL
    SELECT d.n + 1 FROM remote('127.0.0.{1,2}', currentDatabase(), numbers_for_recursive_cte) AS d
    GLOBAL INNER JOIN (SELECT DISTINCT i FROM r) AS p ON d.n = p.i
    WHERE d.n < 5
)
SELECT DISTINCT i FROM r ORDER BY i
SETTINGS max_recursive_cte_evaluation_depth = 20;

DROP TABLE numbers_for_recursive_cte;
