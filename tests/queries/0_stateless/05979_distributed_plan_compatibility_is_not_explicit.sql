-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- An old `compatibility` leaves `make_distributed_plan` at 0 with `changed = 1`, but that is not
-- the same as the user setting it explicitly: a `distributed_plan_workers_num` that wants a
-- distributed plan is not rejected as a conflict. Setting `make_distributed_plan` afterwards,
-- even to that same value, is explicit and conflicts as usual.

SET compatibility = '25.4';
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;

SELECT 'a workers num is not refused by the value compatibility assigned';
SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3;

SELECT 'but it is refused once the user sets make_distributed_plan explicitly';
SET make_distributed_plan = 0;
SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3; -- { serverError INVALID_SETTING_VALUE }
