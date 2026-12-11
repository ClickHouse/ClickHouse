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
