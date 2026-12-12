-- Under `standard` name matching a double-quoted `"x"` is a different lookup than a folded `x`,
-- also while the folded lookup is in progress: the alias `"x"` is still visible to it.
SET enable_analyzer = 1;
SET column_and_query_name_matching = 'standard';

WITH 1 AS "x", "x" AS X SELECT x;
WITH 1 AS "x", "x" AS X SELECT x FROM values('x UInt8', 2);
SELECT "x" AS x FROM values('x UInt8', 5);
WITH "x" AS x SELECT x FROM values('x UInt8', 7);

-- USING keys that resolve to the same columns are duplicates, whatever their quoting.
SELECT * FROM (SELECT 1 AS Key) l JOIN (SELECT 1 AS Key) r USING (key, "Key"); -- { serverError BAD_ARGUMENTS }
SELECT * FROM (SELECT 1 AS Key) l JOIN (SELECT 1 AS Key) r USING ("Key", key); -- { serverError BAD_ARGUMENTS }
SELECT * FROM (SELECT 1 AS Key) l JOIN (SELECT 1 AS Key) r USING (key, KEY); -- { serverError BAD_ARGUMENTS }
SELECT * FROM (SELECT 1 AS Key, 2 AS key2) l JOIN (SELECT 1 AS Key, 2 AS key2) r USING (key, KEY2);

-- `sensitive` matching is not affected.
SET column_and_query_name_matching = 'sensitive';
WITH 1 AS "x", "x" AS X SELECT x;
SELECT * FROM (SELECT 1 AS Key, 1 AS key) l JOIN (SELECT 1 AS Key, 1 AS key) r USING (key, "Key");
