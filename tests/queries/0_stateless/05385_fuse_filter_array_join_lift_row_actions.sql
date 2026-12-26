-- A row-only part of a filter fused into ARRAY JOIN must be computed before the ARRAY JOIN, not broadcast to every element.

-- fusion is skipped for serialized plans, pin it so the plan-shape checks hold in the distributed-plan suite
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS t_aj_lift;
CREATE TABLE t_aj_lift (id String, items Array(String), tags Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_aj_lift SELECT '1', arrayMap(i -> concat('item-', toString(i)), range(8000)), ['tag'];

-- the filter is fused, and `has` is computed once, below the ARRAY JOIN, instead of inside the element filter
SELECT count() FROM (EXPLAIN compact = 0, actions = 1 SELECT id, item, tag FROM t_aj_lift ARRAY JOIN items AS item ARRAY JOIN tags AS tag WHERE NOT (has(items, 'item-1') AND item = 'item-1')) WHERE explain ILIKE '%Element filter column%';
-- Run without parallel replicas: with plan-based parallel replicas, `has` is computed in the fragment shipped
-- to the replicas, and EXPLAIN does not print the actions of a shipped fragment.
SELECT count() FROM (EXPLAIN compact = 0, actions = 1 SELECT id, item, tag FROM t_aj_lift ARRAY JOIN items AS item ARRAY JOIN tags AS tag WHERE NOT (has(items, 'item-1') AND item = 'item-1') SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION has(%';

SELECT count() FROM t_aj_lift ARRAY JOIN items AS item ARRAY JOIN tags AS tag WHERE NOT (has(items, 'item-1') AND item = 'item-1') SETTINGS max_memory_usage = '100Mi';
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item ARRAY JOIN tags AS tag WHERE NOT (has(items, 'item-1') AND item = 'item-1') SETTINGS query_plan_fuse_filter_into_array_join = 0;

DROP TABLE t_aj_lift;

-- Broadcasting the numeric array into the element filter would require 8000 * 8000 * 8 bytes.
CREATE TABLE t_aj_lift (items Array(UInt64), needle Nullable(UInt64)) ENGINE = Memory;
INSERT INTO t_aj_lift SELECT range(8000), toUInt64(1);
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (has(items, toUInt64(1)) AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (indexOf(items, toUInt64(1)) > 0 AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (arraySum(items) > 0 AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (has(items, needle) AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (arraySum(x -> x, items) > 0 AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (countEqual(items, toUInt64(1)) > 0 AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (arrayMax(items) > 0 AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;

-- Skip empty slices, keep the tail of the large row and resume at the following row.
TRUNCATE TABLE t_aj_lift;
INSERT INTO t_aj_lift SELECT multiIf(number = 0, range(8000), number = 1, [], [42, 43]), if(number = 0, 1, 42) FROM numbers(3);
SELECT item, needle FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (arrayMax(items) > 100 AND item < 7998)
ORDER BY item SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1;
DROP TABLE t_aj_lift;

CREATE TABLE t_aj_lift (items Array(Nullable(UInt64))) ENGINE = Memory;
INSERT INTO t_aj_lift SELECT range(8000);
SELECT count() FROM t_aj_lift ARRAY JOIN items AS item
WHERE NOT (has(items, toUInt64(1)) AND item = 1)
SETTINGS max_memory_usage = '100Mi', query_plan_fuse_filter_into_array_join = 1, query_plan_lift_up_array_join = 1;
DROP TABLE t_aj_lift;
