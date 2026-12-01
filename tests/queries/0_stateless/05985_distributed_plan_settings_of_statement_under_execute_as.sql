-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- `make_distributed_plan` is inferred for the statement that `EXECUTE AS` wraps, after the `SETTINGS`
-- of that statement are applied, and an explicit `make_distributed_plan = 0` of the session still
-- counts as set there.

SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;

SELECT 'the wrapped statement clears the workers num of the session: no plan';
SET distributed_plan_workers_num = 3;
EXECUTE AS default SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 0;
SET distributed_plan_workers_num = DEFAULT;

SELECT 'an explicit off of the session conflicts with a workers num of the wrapped statement';
SET make_distributed_plan = 0;
EXECUTE AS default SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3; -- { serverError INVALID_SETTING_VALUE }

SELECT 'and stays off when the wrapped statement clears the workers num of the session';
SET distributed_plan_workers_num = 3;
EXECUTE AS default SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 0;
SET distributed_plan_workers_num = DEFAULT;

SELECT 'the explicit off also counts for the rest of a session run as another user';
EXECUTE AS default;
SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3; -- { serverError INVALID_SETTING_VALUE }
