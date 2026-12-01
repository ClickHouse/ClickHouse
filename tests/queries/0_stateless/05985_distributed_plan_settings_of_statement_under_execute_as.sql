-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- `make_distributed_plan` is inferred for the statement that `EXECUTE AS` wraps, after the `SETTINGS`
-- of that statement are applied.

SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_workers_num = 3;

SELECT 'the wrapped statement keeps the workers num of the session: plan';
EXECUTE AS default SELECT getSetting('make_distributed_plan');

SELECT 'the wrapped statement clears the workers num of the session: no plan';
EXECUTE AS default SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 0;
