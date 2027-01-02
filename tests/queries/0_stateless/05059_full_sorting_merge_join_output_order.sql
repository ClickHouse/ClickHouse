-- A full sorting merge join emits its result in join-key order, so a sort by that key above it (the pre-sort
-- of the next merge join in a chain, or an `ORDER BY`) must degrade to a merge of the already sorted streams
-- instead of sorting from scratch. https://github.com/ClickHouse/ClickHouse/issues/117679
--
-- Randomized in CI and pinned here so the plan shape is the one described: `join_algorithm`, `max_threads`,
-- `optimize_read_in_order`, `query_plan_join_shard_by_pk_ranges` (both values are exercised explicitly) and
-- the join-order settings.

DROP TABLE IF EXISTS fsmj_order_a;
DROP TABLE IF EXISTS fsmj_order_b;
DROP TABLE IF EXISTS fsmj_order_c;

-- Disable force_primary_key_reverse_order: the row an `ANY` join picks among duplicate keys follows the sorting key direction
SET force_primary_key_reverse_order = 0;

CREATE TABLE fsmj_order_a (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE fsmj_order_b (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE fsmj_order_c (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;

-- Duplicate keys, gaps on every side, and several parts on the left table.
INSERT INTO fsmj_order_a SELECT number % 700, number FROM numbers(1000);
INSERT INTO fsmj_order_a SELECT number % 700, number FROM numbers(1000, 500);
INSERT INTO fsmj_order_b SELECT number % 500 * 2, number FROM numbers(800);
INSERT INTO fsmj_order_c SELECT number % 300 * 3, number FROM numbers(600);

SET join_algorithm = 'full_sorting_merge';
SET max_threads = 4;
SET optimize_read_in_order = 1;
SET optimize_sorting_by_input_stream_properties = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 0;
-- The plan shapes below are the ones of a local plan; the parallel replicas reader introduces its own steps.
SET enable_parallel_replicas = 0;

-- Plan level: `Sort description:` is printed by a full sort, `Prefix sort description:` by a sort that
-- merges already ordered input. A three-table chain has four merge-join sorts, none of them full.
SELECT 'inner chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id);

-- Pipeline level: no `MergeSortingTransform` for two `MergeJoinTransform`s.
SELECT 'inner chain pipeline', countIf(explain LIKE '%MergeSortingTransform%'), countIf(explain LIKE '%MergeJoinTransform%')
FROM (EXPLAIN PIPELINE
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id);

-- A LEFT join keeps the left key order, a RIGHT join keeps the right key order.
SELECT 'left chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id);

SELECT 'right chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a RIGHT JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id);

-- Every row of an INNER join has equal keys on both sides, so when only the key of the other side is kept
-- above the join (`a.id` is not needed there), that key carries the order instead.
SELECT 'inner chain other side plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id);

SELECT 'inner other side', count(), sum(a.v), sum(b.v), sum(c.v), sum(b.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner other side', count(), sum(a.v), sum(b.v), sum(c.v), sum(b.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id;
SELECT 'inner other side', count(), sum(a.v), sum(b.v), sum(c.v), sum(b.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

WITH (SELECT groupArray((id, v)) FROM (SELECT b.id AS id, a.v AS v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY b.id, a.v)) AS rows
SELECT 'inner other side order by result', length(rows), rows = arraySort(rows);

-- The key of the other side is not ordered after an outer join (non-matched rows carry defaults), and a
-- FULL join orders neither side, so these keep one full sort.
SELECT 'left chain other side plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id);

SELECT 'full chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a FULL JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id);

-- An `ORDER BY` the join key above a merge join is a merge as well, and it stays correct when the order
-- has to be finished by a suffix column.
SELECT 'order by plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT a.id, b.v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id, b.v);

WITH (SELECT groupArray((id, v)) FROM (SELECT a.id AS id, b.v AS v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id, b.v)) AS rows
SELECT 'order by result', length(rows), rows = arraySort(rows);

-- A non-monotonic function of the key (`toMonth` is not monotonic on its whole domain) computed above the
-- lower join before the key itself does not hide the key from the merge-join sort of the upper join.
SELECT 'non-monotonic projection chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(s.m) FROM (SELECT toMonth(toDate(a.id)) AS m, a.id AS id FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
    INNER JOIN fsmj_order_c AS c ON s.id = c.id);

SELECT 'non-monotonic projection', count(), sum(s.m), sum(c.v)
FROM (SELECT toMonth(toDate(a.id)) AS m, a.id AS id FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
INNER JOIN fsmj_order_c AS c ON s.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'non-monotonic projection', count(), sum(s.m), sum(c.v)
FROM (SELECT toMonth(toDate(a.id)) AS m, a.id AS id FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
INNER JOIN fsmj_order_c AS c ON s.id = c.id;

-- `JOIN ... USING (k)` merges the two key columns into a single output column, which is still the ordered
-- one, so the chain keeps merging instead of sorting from scratch.
SELECT 'using chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b USING (id) INNER JOIN fsmj_order_c AS c USING (id));

SELECT 'using', count(), sum(a.v), sum(id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b USING (id) INNER JOIN fsmj_order_c AS c USING (id)
SETTINGS join_algorithm = 'hash';
SELECT 'using', count(), sum(a.v), sum(id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b USING (id) INNER JOIN fsmj_order_c AS c USING (id);

-- When the join keys are not the sorting key of the tables, the table-side sorts stay full sorts, but the
-- sort above the first join is still a merge.
SELECT 'unsorted keys chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.id) FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.v = b.v INNER JOIN fsmj_order_c AS c ON a.v = c.v);

-- `parallel_full_sorting_merge` is sharded by the hash of the keys instead, on every level of the chain:
-- every merge-join sort is scattered and sorted from scratch.
SELECT 'parallel unsorted keys chain pipeline', countIf(explain LIKE '%ScatterByPartitionTransform%'), countIf(explain LIKE '%MergeSortingTransform%'), countIf(explain LIKE '%MergingSortedTransform%')
FROM (EXPLAIN PIPELINE
    SELECT sum(a.id) FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.v = b.v INNER JOIN fsmj_order_c AS c ON a.v = c.v
    SETTINGS join_algorithm = 'parallel_full_sorting_merge');

-- Results match the hash join, with and without sharding the joins by primary-key ranges.
SELECT 'inner', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id;
SELECT 'inner', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'left', count(), sum(a.v), sum(b.v), sum(c.v), countIf(b.id = 0), countIf(c.id = 0)
FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'left', count(), sum(a.v), sum(b.v), sum(c.v), countIf(b.id = 0), countIf(c.id = 0)
FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id;
SELECT 'left', count(), sum(a.v), sum(b.v), sum(c.v), countIf(b.id = 0), countIf(c.id = 0)
FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'right', count(), sum(a.v), sum(b.v), sum(c.v), countIf(a.id = 0)
FROM fsmj_order_a AS a RIGHT JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'right', count(), sum(a.v), sum(b.v), sum(c.v), countIf(a.id = 0)
FROM fsmj_order_a AS a RIGHT JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id;
SELECT 'right', count(), sum(a.v), sum(b.v), sum(c.v), countIf(a.id = 0)
FROM fsmj_order_a AS a RIGHT JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'left use nulls', count(), sum(a.v), sum(b.v), sum(c.v), countIf(b.id IS NULL), countIf(c.id IS NULL)
FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_algorithm = 'hash', join_use_nulls = 1;
SELECT 'left use nulls', count(), sum(a.v), sum(b.v), sum(c.v), countIf(b.id IS NULL), countIf(c.id IS NULL)
FROM fsmj_order_a AS a LEFT JOIN fsmj_order_b AS b ON a.id = b.id LEFT JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_use_nulls = 1;

SELECT 'unsorted keys', count(), sum(a.id), sum(b.id), sum(c.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.v = b.v INNER JOIN fsmj_order_c AS c ON a.v = c.v
SETTINGS join_algorithm = 'hash';
SELECT 'unsorted keys', count(), sum(a.id), sum(b.id), sum(c.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.v = b.v INNER JOIN fsmj_order_c AS c ON a.v = c.v;
SELECT 'unsorted keys', count(), sum(a.id), sum(b.id), sum(c.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.v = b.v INNER JOIN fsmj_order_c AS c ON a.v = c.v
SETTINGS join_algorithm = 'parallel_full_sorting_merge';

-- With `query_plan_join_shard_by_pk_ranges` the lower join is sharded by primary-key ranges, while the upper
-- join, whose right key is not the primary key of its table, stays a single merge join: the merge-join sort
-- between them has to merge the shards back into one stream instead of keeping one stream per shard.
SELECT 'pk range sharding mixed plan', countIf(explain LIKE '%Sharding:%')
FROM (EXPLAIN actions = 1
    SELECT count() FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.v
    SETTINGS query_plan_join_shard_by_pk_ranges = 1);

SELECT 'pk range sharding mixed', count(), sum(a.v), sum(b.v), sum(c.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.v
SETTINGS join_algorithm = 'hash';
SELECT 'pk range sharding mixed', count(), sum(a.v), sum(b.v), sum(c.id)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.v
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

-- The same with the lower join in a sorted subquery.
SELECT 'pk range sharding sorted subquery', count(), sum(s.k), sum(c.id)
FROM (SELECT a.id AS k FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id) AS s
INNER JOIN fsmj_order_c AS c ON s.k = c.v
SETTINGS join_algorithm = 'hash';
SELECT 'pk range sharding sorted subquery', count(), sum(s.k), sum(c.id)
FROM (SELECT a.id AS k FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id) AS s
INNER JOIN fsmj_order_c AS c ON s.k = c.v
SETTINGS query_plan_join_shard_by_pk_ranges = 1;
SELECT 'pk range sharding sorted subquery', count(), sum(s.k), sum(c.id)
FROM (SELECT a.id AS k FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id) AS s
INNER JOIN fsmj_order_c AS c ON s.k = c.v
SETTINGS query_plan_join_shard_by_pk_ranges = 1, join_algorithm = 'parallel_full_sorting_merge';

-- Swapping the join sides (`query_plan_join_swap_table`, applied by the join order optimizer) keeps the order
-- of the side that ends up ordered: the plan children and the kind are swapped before the merge join is built.
-- The legacy planner does not swap a merge join at all (it only swaps `FillRightFirst` joins).
SELECT 'swapped chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
    SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10);

SELECT 'swapped', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10;
SELECT 'swapped', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10, query_plan_join_shard_by_pk_ranges = 1;
SELECT 'swapped', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10;

WITH (SELECT groupArray((id, v)) FROM (SELECT a.id AS id, b.v AS v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id, b.v SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10)) AS rows
SELECT 'swapped order by result', length(rows), rows = arraySort(rows);
WITH (SELECT groupArray((id, v)) FROM (SELECT b.id AS id, a.v AS v FROM fsmj_order_a AS a RIGHT JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY b.id, a.v SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10)) AS rows
SELECT 'swapped right order by result', length(rows), rows = arraySort(rows);

-- `ANY` and `ASOF` merge joins walk the inputs in the same way, so they keep the order of the ordered side.
SELECT 'any chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a LEFT ANY JOIN fsmj_order_b AS b ON a.id = b.id INNER ANY JOIN fsmj_order_c AS c ON a.id = c.id);

-- `ANY` may take any of the duplicate rows of the right side, so only the right keys are summed.
SELECT 'any', count(), sum(a.v), sum(b.id), sum(c.id)
FROM fsmj_order_a AS a LEFT ANY JOIN fsmj_order_b AS b ON a.id = b.id LEFT ANY JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'any', count(), sum(a.v), sum(b.id), sum(c.id)
FROM fsmj_order_a AS a LEFT ANY JOIN fsmj_order_b AS b ON a.id = b.id LEFT ANY JOIN fsmj_order_c AS c ON a.id = c.id;

WITH (SELECT groupArray((id, v)) FROM (SELECT a.id AS id, a.v AS v FROM fsmj_order_a AS a LEFT ANY JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY a.id, a.v)) AS rows
SELECT 'any order by result', length(rows), rows = arraySort(rows);

SELECT 'asof chain plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v)
    FROM fsmj_order_a AS a ASOF LEFT JOIN fsmj_order_b AS b ON a.id = b.id AND a.v >= b.v INNER JOIN fsmj_order_c AS c ON a.id = c.id);

SELECT 'asof', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a ASOF LEFT JOIN fsmj_order_b AS b ON a.id = b.id AND a.v >= b.v INNER JOIN fsmj_order_c AS c ON a.id = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'asof', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fsmj_order_a AS a ASOF LEFT JOIN fsmj_order_b AS b ON a.id = b.id AND a.v >= b.v INNER JOIN fsmj_order_c AS c ON a.id = c.id;

WITH (SELECT groupArray((id, v)) FROM (SELECT a.id AS id, b.v AS v FROM fsmj_order_a AS a ASOF INNER JOIN fsmj_order_b AS b ON a.id = b.id AND a.v >= b.v ORDER BY a.id, b.v)) AS rows
SELECT 'asof order by result', length(rows), rows = arraySort(rows);

-- Every row of an INNER join has equal keys, so when a join keeps both of them, or keeps a column that a join below
-- made equal to its key, a sort by any of these columns merges the sorted streams as well.
SELECT 'inner chain both keys plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v) + sum(d.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
    INNER JOIN fsmj_order_b AS d ON a.id = d.id);

SELECT 'inner chain both keys filter plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(b.v) + sum(c.v) + sum(d.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
    INNER JOIN fsmj_order_b AS d ON a.id = d.id
    WHERE a.v + b.v > 100);

SELECT 'inner subquery other side plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(d.v) FROM fsmj_order_a AS a
    INNER JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
    INNER JOIN fsmj_order_b AS d ON s.y = d.id);

SELECT 'inner subquery function of key plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT count(), sum(length(s.sx)) FROM (SELECT toString(a.id) AS sx, b.id AS y FROM fsmj_order_a AS a
    INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s INNER JOIN fsmj_order_c AS c ON s.y = c.id);

-- Not through an outer join: its non-matched rows carry defaults on the other side.
SELECT 'left subquery other side plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT sum(a.v) + sum(d.v) FROM fsmj_order_a AS a
    LEFT JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
    INNER JOIN fsmj_order_b AS d ON s.y = d.id);

SELECT 'inner both keys order by plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT b.id, a.id, a.v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY b.id, a.v);

WITH (SELECT groupArray((id, aid, v)) FROM (SELECT b.id AS id, a.id AS aid, a.v AS v FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY b.id, a.v)) AS rows
SELECT 'inner both keys order by result', length(rows), rows = arraySort(rows);

-- A column that an expression keeps only through a monotonic function stays sorted that way, also when an equal
-- column passes through unchanged.
SELECT 'inner monotonic function of key order by plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT b.id FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY intDiv(a.id, 10));

WITH (SELECT groupArray(intDiv(id, 10)) FROM (SELECT b.id AS id FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id ORDER BY intDiv(a.id, 10))) AS rows
SELECT 'inner monotonic function of key order by result', length(rows), rows = arraySort(rows);

-- A key compared with two keys of the other side makes all three equal.
SELECT 'inner repeated key order by plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT a.v FROM fsmj_order_b AS b INNER JOIN fsmj_order_a AS a ON b.id = a.id AND b.id = a.v ORDER BY a.v);

WITH (SELECT groupArray(v) FROM (SELECT a.v AS v FROM fsmj_order_b AS b INNER JOIN fsmj_order_a AS a ON b.id = a.id AND b.id = a.v ORDER BY a.v)) AS rows
SELECT 'inner repeated key order by result', length(rows), rows = arraySort(rows);

-- The equalities of a join stay known through a join on another key whose own order is not kept.
SELECT 'inner chain other key between plan', countIf(explain LIKE '%Sort description:%'), countIf(explain LIKE '%Prefix sort description:%')
FROM (EXPLAIN PLAN sorting = 1
    SELECT count(), sum(b.v)
    FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.v = c.v
    INNER JOIN fsmj_order_b AS d ON a.id = d.id INNER JOIN fsmj_order_c AS e ON b.id = e.id);

SELECT 'inner chain both keys', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner chain both keys', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id;
SELECT 'inner chain both keys', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'inner chain both keys where', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id
WHERE a.v + b.v > 100
SETTINGS join_algorithm = 'hash';
SELECT 'inner chain both keys where', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id
WHERE a.v + b.v > 100;
SELECT 'inner chain both keys where', count(), sum(a.v), sum(b.v), sum(c.v), sum(d.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON b.id = c.id
INNER JOIN fsmj_order_b AS d ON a.id = d.id
WHERE a.v + b.v > 100
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'inner subquery other side', count(), sum(a.v), sum(s.y), sum(d.v)
FROM fsmj_order_a AS a
INNER JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner subquery other side', count(), sum(a.v), sum(s.y), sum(d.v)
FROM fsmj_order_a AS a
INNER JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id;
SELECT 'inner subquery other side', count(), sum(a.v), sum(s.y), sum(d.v)
FROM fsmj_order_a AS a
INNER JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'inner subquery function of key', count(), sum(length(s.sx))
FROM (SELECT toString(a.id) AS sx, b.id AS y FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
INNER JOIN fsmj_order_c AS c ON s.y = c.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner subquery function of key', count(), sum(length(s.sx))
FROM (SELECT toString(a.id) AS sx, b.id AS y FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
INNER JOIN fsmj_order_c AS c ON s.y = c.id;
SELECT 'inner subquery function of key', count(), sum(length(s.sx))
FROM (SELECT toString(a.id) AS sx, b.id AS y FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id) AS s
INNER JOIN fsmj_order_c AS c ON s.y = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'left subquery other side', count(), sum(a.v), sum(s.y), sum(d.v), countIf(s.y = 0)
FROM fsmj_order_a AS a
LEFT JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id
SETTINGS join_algorithm = 'hash';
SELECT 'left subquery other side', count(), sum(a.v), sum(s.y), sum(d.v), countIf(s.y = 0)
FROM fsmj_order_a AS a
LEFT JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id;
SELECT 'left subquery other side', count(), sum(a.v), sum(s.y), sum(d.v), countIf(s.y = 0)
FROM fsmj_order_a AS a
LEFT JOIN (SELECT b.id AS x, c.id AS y FROM fsmj_order_b AS b INNER JOIN fsmj_order_c AS c ON b.id = c.id) AS s ON a.id = s.x
INNER JOIN fsmj_order_b AS d ON s.y = d.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

SELECT 'inner chain other key between', count(), sum(b.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.v = c.v
INNER JOIN fsmj_order_b AS d ON a.id = d.id INNER JOIN fsmj_order_c AS e ON b.id = e.id
SETTINGS join_algorithm = 'hash';
SELECT 'inner chain other key between', count(), sum(b.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.v = c.v
INNER JOIN fsmj_order_b AS d ON a.id = d.id INNER JOIN fsmj_order_c AS e ON b.id = e.id;
SELECT 'inner chain other key between', count(), sum(b.v)
FROM fsmj_order_a AS a INNER JOIN fsmj_order_b AS b ON a.id = b.id INNER JOIN fsmj_order_c AS c ON a.v = c.v
INNER JOIN fsmj_order_b AS d ON a.id = d.id INNER JOIN fsmj_order_c AS e ON b.id = e.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1;

DROP TABLE fsmj_order_a;
DROP TABLE fsmj_order_b;
DROP TABLE fsmj_order_c;
