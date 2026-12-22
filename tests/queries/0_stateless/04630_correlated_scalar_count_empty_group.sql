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

-- With `correlated_subqueries_default_join_kind = 'left'` the outer input is not buffered: the bare count is filled after
-- the result join, the projection over it needs the restore join and stays NULL.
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

-- `countDistinct` with a `count_distinct_implementation` that does not advertise the empty-input default.
SELECT o.number, (SELECT countDistinct(i.number) FROM numbers(2, 1) AS i WHERE i.number = o.number) AS c
FROM numbers(1, 2) AS o
ORDER BY o.number
SETTINGS count_distinct_implementation = 'uniqCombined';

SELECT o.number,
    (SELECT uniqCombined64(i.number) FROM numbers(2, 1) AS i WHERE i.number = o.number) AS c,
    (SELECT countIfDistinct(i.number, i.number > 0) FROM numbers(2, 1) AS i WHERE i.number = o.number) AS ci
FROM numbers(1, 2) AS o
ORDER BY o.number
SETTINGS count_distinct_implementation = 'uniqCombined64';

-- Without the in-memory buffer the restore join is not applied, because a clone of the outer plan could read other rows,
-- but a bare count is filled after the result join: the empty group is 0, a nonempty one keeps its count, and a source
-- that cannot be cloned still works.
SELECT count(), countIf(c = 1)
FROM (SELECT o.k, (SELECT count() FROM numbers(100000) AS i WHERE i.number = o.k) AS c
    FROM (SELECT rand64() % 100000 AS k FROM numbers(10)) AS o)
SETTINGS correlated_subqueries_default_join_kind = 'left';

SELECT count(), countIf(c = 1)
FROM (SELECT o.k, (SELECT count() FROM numbers(100000) AS i WHERE i.number = o.k) AS c
    FROM (SELECT rand64() % 100000 AS k FROM numbers(10)) AS o)
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

SELECT o.k, (SELECT count() FROM numbers(2) AS i WHERE i.number = o.k) AS c
FROM values('k UInt64', (0), (1), (5)) AS o
ORDER BY o.k
SETTINGS correlated_subqueries_default_join_kind = 'left';

SELECT o.k, (SELECT count() FROM numbers(2) AS i WHERE i.number = o.k) AS c
FROM values('k UInt64', (0), (1), (5)) AS o
ORDER BY o.k
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

-- With the default buffer, the same queries restore the empty group.
SELECT o.k, (SELECT count() FROM numbers(2) AS i WHERE i.number = o.k) AS c
FROM values('k UInt64', (0), (1), (5)) AS o
ORDER BY o.k;

-- The restore runs with a `join_algorithm` list that cannot execute its join, also for `LATERAL`.
SELECT o.number, (SELECT count() FROM numbers(2) AS i WHERE i.number = o.number) AS c
FROM numbers(3) AS o
ORDER BY o.number
SETTINGS join_algorithm = 'direct';

SELECT o.number, (SELECT count() FROM numbers(2) AS i WHERE i.number = o.number) AS c
FROM numbers(3) AS o
ORDER BY o.number
SETTINGS join_algorithm = 'inequality';

SELECT o.number, l.c
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct', allow_experimental_lateral_join = 1;

-- A sort limit with `break` does not truncate the sorts of the restore join (the queries have no `ORDER BY` of their own).
SELECT arraySort(groupArray((number, c)))
FROM (SELECT o.number, (SELECT count() FROM numbers(3) AS i WHERE i.number = o.number) AS c FROM numbers(4) AS o)
SETTINGS join_algorithm = 'full_sorting_merge', max_rows_to_sort = 1, sort_overflow_mode = 'break', max_block_size = 1, max_threads = 1;

SELECT arraySort(groupArray((number, c)))
FROM (SELECT o.number, l.c FROM numbers(4) AS o LEFT JOIN LATERAL (SELECT count() AS c FROM numbers(3) AS i WHERE i.number = o.number) AS l ON true)
SETTINGS join_algorithm = 'full_sorting_merge', max_rows_to_sort = 1, sort_overflow_mode = 'break', max_block_size = 1, max_threads = 1,
    allow_experimental_lateral_join = 1;

-- A bare counting aggregate needs no restore join: its empty group is filled after the JOIN to generate result stream.
-- A projection over it still restores the group with a second join.
SELECT countIf(explain LIKE '%Join (%')
FROM (EXPLAIN SELECT o.number, (SELECT count() FROM numbers(3) AS i WHERE i.number = o.number) FROM numbers(4) AS o)
SETTINGS correlated_subqueries_default_join_kind = 'right', correlated_subqueries_use_in_memory_buffer = 1,
    correlated_subqueries_substitute_equivalent_expressions = 1, make_distributed_plan = 0;

SELECT countIf(explain LIKE '%Join (%')
FROM (EXPLAIN SELECT o.number, (SELECT count() + 1 FROM numbers(3) AS i WHERE i.number = o.number) FROM numbers(4) AS o)
SETTINGS correlated_subqueries_default_join_kind = 'right', correlated_subqueries_use_in_memory_buffer = 1,
    correlated_subqueries_substitute_equivalent_expressions = 1, make_distributed_plan = 0;

-- The nested counting aggregate keeps its restore: the outer count is 1 for every outer row.
SELECT o.number, (SELECT count() FROM (SELECT count() FROM numbers(3) AS i WHERE i.number = o.number)) FROM numbers(4) AS o
ORDER BY o.number
SETTINGS correlated_subqueries_default_join_kind = 'right', correlated_subqueries_use_in_memory_buffer = 1, make_distributed_plan = 0;

-- An `arrayJoin` above the counting aggregate can drop the row of a nonempty group, whose result then stays NULL.
SELECT o.number, (SELECT c FROM (SELECT count() AS c, arrayJoin(if(c = 2, emptyArrayUInt8(), [1])) AS a FROM values('n UInt8', 0, 1, 1, 2) AS i WHERE i.n = o.number))
FROM numbers(4) AS o
ORDER BY o.number
SETTINGS correlated_subqueries_default_join_kind = 'right', correlated_subqueries_use_in_memory_buffer = 1, make_distributed_plan = 0;

-- The function `merge` over the states of a counting aggregate counts like `countMerge`.
SELECT o.number,
    (SELECT merge(i.s) FROM (SELECT number, countState() AS s FROM numbers(2) GROUP BY number) AS i WHERE i.number = o.number),
    (SELECT mergeIf(i.s, i.number < 5) FROM (SELECT number, countState() AS s FROM numbers(2) GROUP BY number) AS i WHERE i.number = o.number),
    (SELECT merge(i.u) + 1 FROM (SELECT number, uniqExactState(number) AS u FROM numbers(2) GROUP BY number) AS i WHERE i.number = o.number)
FROM numbers(3) AS o
ORDER BY o.number
SETTINGS correlated_subqueries_default_join_kind = 'right', correlated_subqueries_use_in_memory_buffer = 1, make_distributed_plan = 0;

-- Without the buffer a bare `count()` / `uniqExact()` is filled after the result join, also in a distributed plan, unless
-- another keyless aggregate is below it.
SELECT o.k, (SELECT count() FROM t04630_inner AS i WHERE i.k = o.k) AS c, (SELECT uniqExact(i.v) FROM t04630_inner AS i WHERE i.k = o.k) AS u
FROM t04630_outer AS o
ORDER BY o.k
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

SELECT o.number, (SELECT count() FROM numbers(1) AS i WHERE i.number = o.number) AS c
FROM numbers(2) AS o
ORDER BY o.number
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2;

SELECT o.number, (SELECT count() FROM (SELECT count() FROM numbers(3) AS i WHERE i.number = o.number)) FROM numbers(4) AS o
ORDER BY o.number
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

DROP TABLE t04630_outer;
DROP TABLE t04630_inner;
