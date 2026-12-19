-- Random settings limits: ratio_of_defaults_for_sparse_serialization=(0.9375, None)
-- a where condition copied across a join must not throw on null keys of the other table

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS d;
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

-- a condition on a column the join needs to be not null, pushed to the table of that column
SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE CAST(r.k, 'UInt64') >= 0;
SELECT count() FROM r INNER JOIN l ON r.k = l.k WHERE CAST(r.k, 'UInt64') >= 0;
SELECT count() FROM r LEFT SEMI JOIN l ON r.k = l.k WHERE CAST(r.k, 'UInt64') >= 0;
SELECT count() FROM r INNER JOIN l ON r.k + 5 = l.k WHERE CAST(r.k, 'UInt64') >= 0;
-- a key that every branch of a disjunction compares
SELECT count() FROM l INNER JOIN r ON l.k = r.k OR l.k + 5 = r.k WHERE CAST(r.k, 'UInt64') >= 0;
SELECT count() FROM (SELECT k, k * 2 AS v FROM l) AS a INNER JOIN r ON a.k = r.k
    WHERE (CAST(r.k, 'UInt64') > 5 AND a.v = 12) OR (CAST(r.k, 'UInt64') < 2 AND a.v = 2)
    SETTINGS use_join_disjunctions_push_down = 1;
-- a table whose rows that match nothing stay gets no check
SELECT count() FROM r LEFT JOIN l ON r.k = l.k WHERE isNull(r.k) OR r.k > 0;
SELECT count() FROM r LEFT ANTI JOIN l ON r.k = l.k WHERE isNull(r.k) OR r.k > 0;
-- nor a key with which one branch of a disjunction matches a null
SELECT count() FROM l INNER JOIN r ON l.k = r.k OR l.k = ifNull(r.k, 7) WHERE isNull(r.k) OR r.k > 0;
-- nor does a key compared as `Dynamic`, where a null key matches a null key
CREATE TABLE d (k Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO d VALUES (NULL), (1::UInt64);
SELECT count() FROM r INNER JOIN d ON r.k = d.k WHERE isNull(r.k) OR r.k > 0 SETTINGS allow_dynamic_type_in_join_keys = 1;
-- but an inequality with such a key rejects a null key, so the condition gets the check
SELECT count() FROM r INNER JOIN d ON r.k <= d.k WHERE CAST(r.k, 'UInt64') >= 0 SETTINGS allow_dynamic_type_in_join_keys = 1;
-- and such a key does not make the left join below it an inner one
SELECT count() FROM l LEFT JOIN r ON l.k = r.k INNER JOIN d ON r.k = d.k
    SETTINGS allow_dynamic_type_in_join_keys = 1, query_plan_convert_outer_join_to_inner_join = 1,
    query_plan_convert_outer_join_to_inner_join_transitively = 1;
DROP TABLE d;

DROP TABLE l;
DROP TABLE r;
