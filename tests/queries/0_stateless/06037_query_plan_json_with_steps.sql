-- Tags: no-old-analyzer

-- Verifies `log_query_plans_with_steps`: a query has its plan captured only if the plan has one of
-- the listed steps, the steps of the plans that a step holds included. A query that is not captured
-- still writes its `system.query_log` rows, with an empty `query_plan` column.
--
-- Rows are matched on `log_comment` rather than on the query text, and on `currentDatabase()` so a
-- parallel run cannot be seen.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS mrg_a;
DROP TABLE IF EXISTS mrg_b;
DROP TABLE IF EXISTS mrg;

CREATE TABLE t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number % 10, number FROM numbers(1000);

CREATE TABLE mrg_a (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE mrg_b (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO mrg_a SELECT number FROM numbers(100);
INSERT INTO mrg_b SELECT number + 100 FROM numbers(100);
CREATE TABLE mrg (k UInt64) ENGINE = Merge(currentDatabase(), '^mrg_[ab]$');

SET log_queries = 1, log_queries_probability = 1, log_query_plans = 1;

-- The default, an empty list, captures any plan.
SELECT v FROM t ORDER BY v LIMIT 3 SETTINGS log_comment = '06037_default' FORMAT Null;

-- The plan has the listed step.
SELECT k, count() FROM t GROUP BY k SETTINGS log_query_plans_with_steps = 'Aggregating', log_comment = '06037_listed' FORMAT Null;

-- The plan has none of the listed steps: no plan, but the row is still written.
SELECT v FROM t ORDER BY v LIMIT 3 SETTINGS log_query_plans_with_steps = 'Aggregating', log_comment = '06037_not_listed' FORMAT Null;

-- Any one of the steps is enough. Spaces around the names and a trailing comma are ignored.
SELECT v FROM t ORDER BY v LIMIT 3 SETTINGS log_query_plans_with_steps = ' Join , Sorting ,', log_comment = '06037_any_of' FORMAT Null;

-- A list of only separators and spaces is empty, so it captures any plan.
SELECT v FROM t ORDER BY v LIMIT 3 SETTINGS log_query_plans_with_steps = ' , ', log_comment = '06037_only_separators' FORMAT Null;

-- Names are compared exactly.
SELECT k, count() FROM t GROUP BY k SETTINGS log_query_plans_with_steps = 'aggregating', log_comment = '06037_case' FORMAT Null;

-- A step of a child plan counts: the plan of a query reading a `Merge` table has `ReadFromMerge`
-- at the top and the `ReadFromMergeTree` steps of the underlying tables in its child plans.
SELECT count() FROM mrg WHERE k % 3 = 0 SETTINGS log_query_plans_with_steps = 'ReadFromMergeTree', log_comment = '06037_child_plan' FORMAT Null;

-- It applies together with the sampling: a query that has the step but is not selected has no plan.
SELECT k, count() FROM t GROUP BY k SETTINGS log_query_plans_with_steps = 'Aggregating', log_query_plans_probability = 0, log_comment = '06037_not_sampled' FORMAT Null;

SET log_query_plans = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    count(),
    countIf(toJSONString(query_plan) != '{}'),
    -- A captured plan is the whole plan, with the listed step in it.
    countIf(position(toJSONString(query_plan), '"NodeType":"Aggregating"') > 0),
    countIf(position(toJSONString(query_plan), '"NodeType":"ReadFromMergeTree"') > 0),
    -- Only the `Merge` query has `ReadFromMerge`, with its `ReadFromMergeTree` steps below it.
    countIf(position(toJSONString(query_plan), '"NodeType":"ReadFromMerge"') > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN (
        '06037_default', '06037_listed', '06037_not_listed', '06037_any_of',
        '06037_only_separators', '06037_case', '06037_child_plan', '06037_not_sampled')
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE mrg;
DROP TABLE mrg_a;
DROP TABLE mrg_b;
DROP TABLE t;
