-- A recursive CTE used as the right side of IN must be evaluated with its recursion,
-- exactly as when it is read in FROM: https://github.com/ClickHouse/ClickHouse/issues/142082

DROP VIEW IF EXISTS v;
DROP TABLE IF EXISTS r;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 3 IN r, 6 IN r, 3 NOT IN r, 6 NOT IN r, 3 IN (r), 3 GLOBAL IN r, 6 GLOBAL NOT IN r;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 3 IN r, 6 IN r, 3 NOT IN r, 6 NOT IN r, 3 GLOBAL IN r, 6 GLOBAL NOT IN r, NULL IN r SETTINGS transform_null_in = 1;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT groupArray(number) FROM (SELECT number FROM numbers(8) WHERE number IN r ORDER BY number);

WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 5 IN r, 6 IN r;

WITH RECURSIVE r AS (SELECT 1 AS a, 10 AS b UNION ALL SELECT a + 1, b + 10 FROM r WHERE a < 3)
SELECT (2, 20) IN r, (2, 30) IN r;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT (SELECT 5 IN r);

-- With remote shards.
-- A recursive CTE cannot be shipped to the shards in a serialized query plan (ReadFromRecursiveCTEStep is not serializable).
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT count() FROM remote('127.0.0.1,localhost', numbers(10)) WHERE number IN r SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT count() FROM remote('127.0.0.1,localhost', numbers(10)) WHERE number GLOBAL IN r SETTINGS prefer_localhost_replica = 0;

-- Three branches: IN sees the same set as FROM.
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 10 FROM r WHERE n < 10 UNION ALL SELECT n + 100 FROM r WHERE n < 100)
SELECT arraySort(groupArray(number)) FROM numbers(200) WHERE number IN r;
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 10 FROM r WHERE n < 10 UNION ALL SELECT n + 100 FROM r WHERE n < 100)
SELECT arraySort(groupArray(n)) FROM r;

-- The working table has priority over a CTE that the recursive member declares, for IN as for FROM.
WITH RECURSIVE p AS (
    SELECT 1 AS n
    UNION ALL
    WITH p AS (SELECT 2 AS n)
    SELECT n FROM p WHERE n = 2
)
SELECT 2 IN p;
WITH RECURSIVE p AS (SELECT 1 AS n UNION ALL WITH p AS (SELECT 2 AS n) SELECT n + 10 FROM p WHERE n < 10)
SELECT 11 IN p, 12 IN p;
WITH RECURSIVE p AS (SELECT 1 AS n UNION ALL WITH p AS (SELECT 2 AS n) SELECT n + 10 FROM p WHERE n < 10)
SELECT arraySort(groupArray(n)) FROM p;

-- No self-reference.
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT 2)
SELECT 2 IN r, 3 IN r;

-- A union that does not read itself may repeat a column name.
WITH RECURSIVE
    seq AS (
        SELECT 1 AS n
        UNION ALL
        SELECT n + 1 FROM seq WHERE n < 3
    ),
    pairs AS (SELECT 1, 1 UNION ALL SELECT 3, 3)
SELECT n FROM seq WHERE (n, n) IN pairs ORDER BY n;

WITH RECURSIVE pairs AS (SELECT 1, 1 UNION ALL SELECT 3, 3)
SELECT (3, 3) IN pairs, (3, 3) IN (SELECT * FROM pairs), (2, 2) IN pairs;
WITH RECURSIVE pairs AS (SELECT 1, 1 UNION ALL SELECT 3, 3)
SELECT * FROM pairs ORDER BY ALL;
WITH RECURSIVE p AS (SELECT 5 AS `1_1`, 1, 1 UNION ALL SELECT 5, 1, 1)
SELECT (5, 1, 1) IN p, (5, 1, 2) IN p;

-- A union that does not read itself keeps the column types of an ordinary union.
WITH RECURSIVE
    seq AS (
        SELECT toUInt64(1) AS n
        UNION ALL SELECT n + 1 FROM seq WHERE n < 3
    ),
    choices AS (SELECT toUInt64(1) UNION ALL SELECT 1.5)
SELECT n FROM seq WHERE n IN choices ORDER BY n;

WITH RECURSIVE r AS (SELECT 1 AS n, 1 AS n UNION ALL SELECT n + 1, n + 1 FROM r WHERE n < 5)
SELECT * FROM r; -- { serverError ILLEGAL_COLUMN }
WITH RECURSIVE r AS (SELECT 1 AS n, 1 AS n UNION ALL SELECT n + 1, n + 1 FROM r WHERE n < 5)
SELECT (2, 2) IN r; -- { serverError ILLEGAL_COLUMN }

-- A table with the name of the CTE must not be read by the recursive CTE.
CREATE TABLE r (n UInt64) ENGINE = Memory;
INSERT INTO r VALUES (2);

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 4 IN r AS in_cte_direct, 4 IN (SELECT n FROM r) AS in_cte_subquery;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 0 IN r, 1 IN r, 2 IN r, 3 IN r, 4 IN r, 5 IN r, 6 IN r;

-- Without RECURSIVE, the CTE reads the table.
WITH r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r)
SELECT 2 IN r, 3 IN r;

SELECT n FROM r;

CREATE VIEW v AS
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT 3 IN r AS x, 6 IN r AS y;
SELECT * FROM v;

DROP VIEW v;
DROP TABLE r;
