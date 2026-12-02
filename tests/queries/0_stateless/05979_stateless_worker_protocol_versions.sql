-- Tags: no-fasttest, no-parallel
-- no-fasttest: a remote distributed plan needs the stateless worker configuration.
-- no-parallel: the failpoints change what this server answers as a worker to every query.

-- With `distributed_plan_check_worker_versions` the initiator asks every worker of the static cluster for its versions before
-- the plan is split, and runs the query locally when a worker reports no versions or one that differs from its own. The worker
-- is this server; failpoints make it answer as another build.

DROP TABLE IF EXISTS t_05979;
CREATE TABLE t_05979 (key UInt64, v UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_05979 SELECT number, number FROM numbers(100000);

-- Distributed aggregation cannot enforce a global max_rows_to_group_by, so pin it to 0.
SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_default_reader_bucket_count = 4,
    distributed_plan_max_rows_to_broadcast = 0, enable_parallel_replicas = 0, max_rows_to_group_by = 0,
    distributed_plan_check_worker_versions = 1;

SELECT 'same versions';
-- Without the fallback, so any other reason not to distribute fails the test.
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_same', distributed_plan_fallback_to_local_execution = 0;

SELECT 'worker reports no versions';
SYSTEM ENABLE FAILPOINT stateless_worker_omit_protocol_versions;
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_none';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SYSTEM DISABLE FAILPOINT stateless_worker_omit_protocol_versions;

SELECT 'worker reports another plan version';
SYSTEM ENABLE FAILPOINT stateless_worker_report_other_plan_version;
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_other';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SYSTEM DISABLE FAILPOINT stateless_worker_report_other_plan_version;

SELECT 'worker reads an older distinct step';
SYSTEM ENABLE FAILPOINT stateless_worker_report_older_distinct_step;
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_older_distinct';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SYSTEM DISABLE FAILPOINT stateless_worker_report_older_distinct_step;

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

SELECT 'distributed';
SELECT log_comment, ProfileEvents['DistributedPlanRemoteTasks'] > 0 AS distributed
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment IN ('05979_same', '05979_none', '05979_other', '05979_older_distinct')
ORDER BY event_time_microseconds;

DROP TABLE t_05979;
