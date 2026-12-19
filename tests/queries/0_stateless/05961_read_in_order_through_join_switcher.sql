-- Tags: no-parallel-replicas
-- Assertions on reading do not hold with parallel replicas.

-- Read-in-order through `JoinSwitcher` (`join_algorithm = 'auto'` without automatic spilling), also after it
-- switches to `MergeJoin` (issue #135259).
SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0;
SET optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_read_in_order_through_join = 1;
SET read_in_order_use_virtual_row = 1;
SET query_plan_join_swap_table = 0;
SET join_use_nulls = 0;
SET join_algorithm = 'auto', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k UInt32, j UInt32) ENGINE = MergeTree ORDER BY k;
-- `j` does not follow the order of `k`.
INSERT INTO l SELECT number, (number * 37) % 150 FROM numbers(1000);

CREATE TABLE r (j UInt32, v String) ENGINE = MergeTree ORDER BY tuple();
-- Every j of [0, 125) exactly twice; j of [125, 150) stays unmatched on the left side.
INSERT INTO r SELECT number % 125, concat('v', toString(number)) FROM numbers(250);

SELECT '-- The left read must be in order';

-- With a randomized `force_primary_key_reverse_order = 1` the sorting key is descending and the same read is `InReverseOrder`.
SELECT groupArray(replaceOne(trim(explain), 'InReverseOrder', 'InOrder')) FROM (
    EXPLAIN PLAN actions = 1
    SELECT l.k, r.v FROM l INNER JOIN r ON l.j = r.j
    ORDER BY l.k LIMIT 3
) WHERE explain LIKE '%ReadType%' OR explain LIKE '%Algorithm%';

-- No LIMIT: for a LEFT JOIN it would be pushed below the join with its own sorting, which reads in order anyway.
SELECT groupArray(replaceOne(trim(explain), 'InReverseOrder', 'InOrder')) FROM (
    EXPLAIN PLAN actions = 1
    SELECT l.k, r.v FROM l LEFT JOIN r ON l.j = r.j
    ORDER BY l.k
) WHERE explain LIKE '%ReadType%' OR explain LIKE '%Algorithm%';

SELECT '-- INNER ALL with the in-memory hash join, in the left order';

SELECT count(), uniqExact(k), arraySort(groupArray(materialize(k))) = groupArray(materialize(k)) FROM (
    SELECT l.k AS k FROM l INNER JOIN r ON l.j = r.j
    ORDER BY l.k
    SETTINGS max_threads = 1
);

SELECT '-- After the switch to MergeJoin (forced by max_rows_in_join), in the left order';

SELECT count(), uniqExact(k), arraySort(groupArray(materialize(k))) = groupArray(materialize(k)) FROM (
    SELECT l.k AS k FROM l INNER JOIN r ON l.j = r.j
    ORDER BY l.k
)
SETTINGS max_rows_in_join = 100, max_threads = 1, log_comment = '05961_read_in_order_through_join_switcher_inner_all';

SELECT count(), countIf(v = ''), arraySort(groupArray(materialize(k))) = groupArray(materialize(k)) FROM (
    SELECT l.k AS k, r.v AS v FROM l LEFT JOIN r ON l.j = r.j
    ORDER BY l.k
)
SETTINGS max_rows_in_join = 100, max_threads = 1, log_comment = '05961_read_in_order_through_join_switcher_left_all';

SELECT count(), countIf(v = ''), arraySort(groupArray(materialize(k))) = groupArray(materialize(k)) FROM (
    SELECT l.k AS k, r.v AS v FROM l LEFT ANY JOIN r ON l.j = r.j
    ORDER BY l.k
)
SETTINGS max_rows_in_join = 100, max_threads = 1, log_comment = '05961_read_in_order_through_join_switcher_left_any';

-- Small output chunks: the sorting by `r.v` trusts the order of `l.k` across chunk boundaries.
SELECT l.k, r.v FROM l INNER JOIN r ON l.j = r.j
ORDER BY l.k, r.v LIMIT 4
SETTINGS max_rows_in_join = 100, max_joined_block_size_rows = 7, log_comment = '05961_read_in_order_through_join_switcher_limit';

SELECT '-- The switch happened';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, used_join_algorithms FROM system.query_log
WHERE current_database = currentDatabase()
  AND type = 'QueryFinish'
  AND event_date >= yesterday()
  AND startsWith(log_comment, '05961_read_in_order_through_join_switcher_')
ORDER BY log_comment;

DROP TABLE l;
DROP TABLE r;
