-- https://github.com/ClickHouse/ClickHouse/issues/143980
-- An unaliased column named `from` at the end of the select list is not a trailing comma followed by a `FROM` clause.

WITH 1 AS from SELECT 0, from;
SELECT * FROM (WITH 1 AS from SELECT 0, from);
WITH 1 AS from SELECT 0, from |> LIMIT 1;
SELECT 1 AS from |> SELECT 0, from;
SELECT 1, FROM numbers(1);
WITH 1 AS from SELECT 0, from
