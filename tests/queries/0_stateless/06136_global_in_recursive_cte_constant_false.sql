-- Folding the filter to false removes the recursive member's only reference to the working table.
WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT number + 1 FROM numbers(10)
    WHERE number GLOBAL IN (SELECT i FROM r) AND number < -2147483647
)
SELECT i FROM r;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT number + 1 FROM numbers(10)
    WHERE number GLOBAL IN (SELECT i FROM r) AND number < 0
    GROUP BY number
)
SELECT i FROM r;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT number + 1 FROM numbers(10)
    HAVING number GLOBAL IN (SELECT i FROM r) AND number < 0
)
SELECT i FROM r;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT number + 1 FROM numbers(10)
    QUALIFY number GLOBAL IN (SELECT i FROM r) AND number < 0
)
SELECT i FROM r;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT count() FROM numbers(10)
    WHERE number GLOBAL IN (SELECT i FROM r) AND number < 0
    GROUP BY toUInt64(1)
)
SELECT i FROM r SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT count() FROM numbers(10)
    WHERE number GLOBAL IN (SELECT i FROM r) AND number < 0
)
SELECT i FROM r SETTINGS empty_result_for_aggregation_by_empty_set = 1;

CREATE TABLE recursive_cte_constant_false_prewhere (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO recursive_cte_constant_false_prewhere SELECT number FROM numbers(10);

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT n + 1 FROM recursive_cte_constant_false_prewhere
    PREWHERE n GLOBAL IN (SELECT i FROM r) AND n < 0
)
SELECT i FROM r;

DROP TABLE recursive_cte_constant_false_prewhere;

WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT l.number + 1
    FROM numbers(10) AS l
    INNER JOIN numbers(10) AS rhs
        ON l.number = rhs.number AND l.number GLOBAL IN (SELECT i FROM r) AND l.number < 0
)
SELECT i FROM r;

-- A keyless aggregate can still emit a row after the optimizer removes the reference.
-- `LIMIT 2` stops the endless recursion; the rows are sorted outside because their order is not guaranteed.
WITH RECURSIVE r AS
(
    SELECT toUInt64(100) AS i
    UNION ALL
    SELECT count() FROM numbers(10)
    WHERE number GLOBAL IN (SELECT i FROM r) AND number < 0
)
SELECT i FROM (SELECT i FROM r LIMIT 2) ORDER BY i SETTINGS empty_result_for_aggregation_by_empty_set = 0;
