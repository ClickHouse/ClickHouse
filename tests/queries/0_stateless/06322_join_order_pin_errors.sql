-- A join order given by `_internal_join_order` for a graph of inner joins: a pair without a join condition becomes a
-- cross join, `JoinOrderPinsApplied` counts the forced graph, and an order that cannot be read is an error.

CREATE TABLE pe_a (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192;
CREATE TABLE pe_b (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192;
CREATE TABLE pe_c (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 8192;
INSERT INTO pe_a SELECT number FROM numbers(100);
INSERT INTO pe_b SELECT number, number % 10 FROM numbers(100);
INSERT INTO pe_c SELECT number FROM numbers(5);

SET enable_analyzer = 1, query_plan_optimize_join_order_limit = 10;

SELECT 'A cross join first: pe_a and pe_c have no join condition';
SET param__internal_join_order = '(pe_a ⋈ pe_c) ⋈ pe_b';
-- The settings keep the plan shape around the forced order: the sides of the joins and the steps around the joins.
EXPLAIN keep_logical_steps = 1, description = 1
SELECT count() FROM pe_a JOIN pe_b ON pe_a.x = pe_b.x JOIN pe_c ON pe_b.y = pe_c.y
SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0,
    query_plan_remove_unused_columns = 1, use_statistics = 0, enable_parallel_replicas = 0;
SELECT count() FROM pe_a JOIN pe_b ON pe_a.x = pe_b.x JOIN pe_c ON pe_b.y = pe_c.y SETTINGS log_comment = '06322_cross';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['JoinOrderPinsApplied'] > 0, ProfileEvents['JoinOrderPinsNotApplied']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06322_cross' AND type = 'QueryFinish';

SELECT 'An order that cannot be read';
SET param__internal_join_order = '(pe_a ⋈ pe_b';
SELECT count() FROM pe_a JOIN pe_b ON pe_a.x = pe_b.x JOIN pe_c ON pe_b.y = pe_c.y; -- { serverError BAD_ARGUMENTS }
SET param__internal_join_order = '{pe_a ⋈ pe_b';
SELECT count() FROM pe_a JOIN pe_b ON pe_a.x = pe_b.x JOIN pe_c ON pe_b.y = pe_c.y; -- { serverError BAD_ARGUMENTS }

SELECT 'Without a pin';
SET param__internal_join_order = '';
SELECT count() FROM pe_a JOIN pe_b ON pe_a.x = pe_b.x JOIN pe_c ON pe_b.y = pe_c.y;

DROP TABLE pe_a;
DROP TABLE pe_b;
DROP TABLE pe_c;
