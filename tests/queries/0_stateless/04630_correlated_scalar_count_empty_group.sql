-- A correlated scalar subquery whose aggregates all count (`count`, `uniq`) is evaluated over an empty correlated
-- group like the uncorrelated query, so it returns 0 instead of NULL. Other aggregates (`sum`, `min`, `avg`) stay NULL.
-- See #111615.

SET enable_analyzer = 1;
SET allow_correlated_subqueries = 1;

DROP TABLE IF EXISTS t04630_outer;
DROP TABLE IF EXISTS t04630_inner;
CREATE TABLE t04630_outer (k Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t04630_inner (k Nullable(UInt8), v Nullable(Int32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t04630_outer VALUES (1), (2), (NULL);
INSERT INTO t04630_inner VALUES (2, 5), (2, NULL), (NULL, 7);

SELECT o.k,
    (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k) AS c,
    (SELECT uniqExact(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS u,
    (SELECT count() + 100 FROM t04630_inner AS i WHERE i.k = o.k) AS e,
    (SELECT [count()] FROM t04630_inner AS i WHERE i.k = o.k) AS a,
    (SELECT c FROM (SELECT count() AS c FROM t04630_inner AS i WHERE i.k = o.k)) AS d,
    (SELECT count() FROM (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k)) AS cc,
    (SELECT arrayJoin([count() + 100]) FROM t04630_inner AS i WHERE i.k = o.k) AS j,
    (SELECT count() FROM t04630_inner AS i WHERE i.k IS NOT DISTINCT FROM o.k) AS n
FROM t04630_outer AS o
ORDER BY o.k
SETTINGS correlated_subqueries_default_join_kind = 'right';

SELECT o.k, (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k) AS c, (SELECT count() + 100 FROM t04630_inner AS i WHERE i.k = o.k) AS e
FROM t04630_outer AS o
ORDER BY o.k
SETTINGS correlated_subqueries_default_join_kind = 'left';

-- With the standard semantics too.
SELECT o.k, (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k) AS c
FROM t04630_outer AS o
ORDER BY o.k
SETTINGS join_use_nulls = 1, aggregate_functions_null_for_empty = 1;

-- Other aggregates stay NULL, also `quantiles`, which counts but gives `[nan]` instead of the default `[]` over an empty
-- input, a `-State` result, and a `count` over one of them, also next to a `count`.
SELECT o.k,
    (SELECT sum(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS s,
    (SELECT min(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS m,
    (SELECT avg(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS a,
    (SELECT count() + sum(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS cs,
    (SELECT length(quantiles(0.5)(i.v)) FROM t04630_inner AS i WHERE i.k = o.k) AS q,
    (SELECT finalizeAggregation(countState()) FROM t04630_inner AS i WHERE i.k = o.k) AS st,
    (SELECT count() FROM (SELECT sum(i.v) FROM t04630_inner AS i WHERE i.k = o.k)) AS cs2,
    (SELECT count() FROM (SELECT sum(i.v) FROM t04630_inner AS i WHERE i.k = o.k UNION ALL SELECT count() FROM t04630_inner AS i WHERE i.k = o.k)) AS cs3
FROM t04630_outer AS o
ORDER BY o.k;

-- No row over an empty group: `HAVING` or `arrayJoin` that rejects it, a user `GROUP BY`, `empty_result_for_aggregation_by_empty_set`.
SELECT o.k,
    (SELECT arrayJoin(arrayFilter(x -> x != 0, [count()])) FROM t04630_inner AS i WHERE i.k = o.k) AS aj,
    (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k HAVING count() > 1) AS h1,
    (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k HAVING count() >= 0) AS h2,
    (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k GROUP BY i.k) AS g,
    (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k SETTINGS empty_result_for_aggregation_by_empty_set = 1) AS r
FROM t04630_outer AS o
ORDER BY o.k;

-- An expression that throws over the empty group throws, like the uncorrelated query.
SELECT o.k, (SELECT intDiv(100, count()) FROM t04630_inner AS i WHERE i.k = o.k) FROM t04630_outer AS o ORDER BY o.k; -- { serverError ILLEGAL_DIVISION }

-- `count(<Nullable column>)` is rewritten to `countIf(not(v.null))` in a correlated subquery, so only the null map is read.
SELECT o.k, (SELECT count(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS c
FROM t04630_outer AS o
ORDER BY o.k
SETTINGS optimize_functions_to_subcolumns = 1;

SELECT countIf(explain LIKE '%function_name: countIf,%'), countIf(explain LIKE '%column_name: v.null,%'), countIf(explain LIKE '%column_name: v,%')
FROM (EXPLAIN QUERY TREE SELECT o.k, (SELECT count(i.v) FROM t04630_inner AS i WHERE i.k = o.k) FROM t04630_outer AS o
    SETTINGS optimize_functions_to_subcolumns = 1);

DROP TABLE t04630_outer;
DROP TABLE t04630_inner;
