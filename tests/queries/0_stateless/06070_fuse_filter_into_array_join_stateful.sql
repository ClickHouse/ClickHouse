-- A filter over ARRAY JOIN is not fused into it when the expression of the filter also computes a stateful function:
-- `rowNumberInAllBlocks` numbers the rows before they are filtered.

SET enable_analyzer = 1;
-- The fusion is skipped when the plan may be shipped to other servers.
SET query_plan_fuse_filter_into_array_join = 1, serialize_query_plan = 0, make_distributed_plan = 0;

SELECT i FROM (SELECT x, rowNumberInAllBlocks() AS i FROM (SELECT arrayJoin([10, 20, 30]) AS x)) WHERE x > 10;
SELECT x, i FROM (SELECT x, rowNumberInAllBlocks() AS i FROM (SELECT [10, 20, 30] AS a) ARRAY JOIN a AS x) WHERE x > 10;
SELECT count() FROM (SELECT x, rowNumberInAllBlocks() AS i FROM (SELECT arrayJoin([10, 20, 30]) AS x)) WHERE x > 10 AND i = 0;

-- Without a stateful function, the filter is still fused.
SELECT count() > 0 FROM (EXPLAIN SELECT x FROM (SELECT arrayJoin([10, 20, 30]) AS x) WHERE x > 10) WHERE explain LIKE '%Element filter column%';
