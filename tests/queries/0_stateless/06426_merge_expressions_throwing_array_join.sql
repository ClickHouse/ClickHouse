DROP TABLE IF EXISTS merge_throwing_array_join;
CREATE TABLE merge_throwing_array_join (a Int64, arr Array(Int64)) ENGINE = Memory;
INSERT INTO merge_throwing_array_join VALUES (1, []);

-- The only source row disappears. Neither query should produce output.
SET query_plan_merge_expressions = 1;
SELECT arr FROM (SELECT arrayJoin(arr) AS arr, a FROM merge_throwing_array_join) WHERE throwIf(a = 1) = 0 ORDER BY arr;
-- Isolate filter push-down across an explicit ARRAY JOIN from expression lift-up.
SELECT arr FROM merge_throwing_array_join ARRAY JOIN arr WHERE throwIf(a = 1) = 0 SETTINGS query_plan_lift_up_array_join = 0;

INSERT INTO merge_throwing_array_join VALUES (2, [20, 10]);

-- Only the discarded row would throw in the outer filter or projection.
SET query_plan_merge_expressions = 0;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 1) = 0 ORDER BY x;
SELECT x, intDiv(10, y - 1) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) ORDER BY x;

SET query_plan_lower_array_join_function = 1;
SET query_plan_merge_expressions = 1;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 1) = 0 ORDER BY x;
SELECT x, intDiv(10, y - 1) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) ORDER BY x;

-- Both expressions must still throw on a surviving row.
SET query_plan_merge_expressions = 0;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 2) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT x, intDiv(10, y - 2) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join); -- { serverError ILLEGAL_DIVISION }

SET query_plan_merge_expressions = 1;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 2) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT x, intDiv(10, y - 2) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join); -- { serverError ILLEGAL_DIVISION }

SET query_plan_lower_array_join_function = 0;
SET query_plan_merge_expressions = 1;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 1) = 0 ORDER BY x;
SELECT x, intDiv(10, y - 1) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) ORDER BY x;

-- Both expressions must still throw on a surviving row.
SET query_plan_merge_expressions = 0;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 2) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT x, intDiv(10, y - 2) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join); -- { serverError ILLEGAL_DIVISION }

SET query_plan_merge_expressions = 1;
SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE throwIf(y = 2) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT x, intDiv(10, y - 2) FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join); -- { serverError ILLEGAL_DIVISION }

SET query_plan_lower_array_join_function = 1;
-- A safe predicate on the same input should still reach the Memory read.
SELECT count() FROM
(
    EXPLAIN actions = 1
    SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE y = 2 ORDER BY x
    SETTINGS query_plan_filter_push_down = 1, optimize_move_to_prewhere = 1, serialize_query_plan = 0
)
WHERE explain LIKE '%Prewhere filter column%';

-- Only the safe conjunct should reach PREWHERE.
SELECT count() FROM
(
    EXPLAIN actions = 1
    SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join) WHERE y = 2 AND throwIf(y = 1) = 0 ORDER BY x
    SETTINGS query_plan_filter_push_down = 1, optimize_move_to_prewhere = 1, serialize_query_plan = 0
)
WHERE explain LIKE '%Prewhere filter column%';

SELECT x FROM (SELECT arrayJoin(arr) AS x, a AS y FROM merge_throwing_array_join)
WHERE y = 2 AND throwIf(y = 1) = 0 ORDER BY x;

DROP TABLE merge_throwing_array_join;
