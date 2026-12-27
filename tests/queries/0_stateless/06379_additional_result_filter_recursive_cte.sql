-- `additional_result_filter` applies to the final result, not to the members of a recursive CTE.

WITH RECURSIVE t AS
(
    SELECT toUInt64(1) AS n
    UNION ALL
    SELECT n + 1 FROM t WHERE n < 3
)
SELECT n AS x FROM t ORDER BY x
SETTINGS additional_result_filter = 'x < 3';

WITH RECURSIVE t AS
(
    SELECT toUInt64(1) AS n
    UNION ALL
    SELECT t.n + 1 AS n FROM t WHERE t.n < 5
)
SELECT n FROM t ORDER BY n
SETTINGS additional_result_filter = 'n != 2';
