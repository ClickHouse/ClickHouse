-- Tags: no-ordinary-database, no-old-analyzer
-- no-ordinary-database: transactions are not supported there.
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- Distributed plan settings that conflict fail every query of the session, which aborts an open
-- transaction. `ROLLBACK` still works, and after it a `SET` can clear the conflict.

BEGIN TRANSACTION;
SET make_distributed_plan = 0, distributed_plan_workers_num = 3, distributed_plan_execute_locally = 1;
SELECT 1; -- { serverError INVALID_SETTING_VALUE }
ROLLBACK;

SET make_distributed_plan = DEFAULT, distributed_plan_workers_num = DEFAULT, distributed_plan_execute_locally = DEFAULT;
SELECT 'the conflict is cleared';
