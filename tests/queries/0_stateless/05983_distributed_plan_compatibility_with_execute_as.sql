-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- `EXECUTE AS` passes the settings that were set to the context of the other user. A value that
-- `compatibility` derived for `make_distributed_plan` is not one of them, so it does not conflict
-- there with a `distributed_plan_workers_num` that wants a distributed plan.

SET compatibility = '25.4';
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;

SELECT 'one statement run as another user';
EXECUTE AS default SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3;

SELECT 'the rest of the session run as another user';
EXECUTE AS default;
SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3;
