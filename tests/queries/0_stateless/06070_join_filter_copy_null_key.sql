-- a where condition copied across a join must not throw on null keys of the other table

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
CREATE TABLE l (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l VALUES (1), (6), (7);
INSERT INTO r VALUES (1), (6), (NULL);

SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
-- the shape of issue 138816
SELECT count() FROM l LEFT JOIN r ON l.k = r.k AND (r.k IS NULL OR l.k <= r.k) WHERE CAST(l.k, 'UInt64') > 5;
-- a key that is an expression, and a key equal to the join key through another join
SELECT count() FROM l INNER JOIN r ON l.k + 5 = r.k WHERE CAST(l.k + 5, 'UInt64') > 5;
SELECT count() FROM l INNER JOIN l AS m ON l.k = m.k INNER JOIN r ON m.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
-- null matches null here, so the rows with a null key stay
SELECT count() FROM r AS a INNER JOIN r AS b ON a.k <=> b.k WHERE ifNull(a.k, 0) = 0;

-- the copy is still pushed down, behind a null check, and a comparison gets no check
SELECT countIf(explain LIKE '%Filter column: k IS NOT NULL AND CAST(k AS UInt64) > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, optimize_move_to_prewhere = 0);
SELECT countIf(explain LIKE '%NOT NULL%') FROM (EXPLAIN actions = 1
    SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE l.k > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, optimize_move_to_prewhere = 0);

DROP TABLE l;
DROP TABLE r;
