-- Tags: no-fasttest, no-parallel
-- no-fasttest: a remote distributed plan needs the stateless worker configuration.
-- no-parallel: the failpoints change the version this server takes for its workers in every query.

-- With `distributed_plan_check_worker_versions` the initiator takes the query plan serialization version of the workers of a
-- static cluster from the configuration (`stateless_worker_client.query_plan_serialization_version`) before the plan is split,
-- and runs the query locally when a worker has no version or one that differs from its own. The worker is this server;
-- failpoints make the initiator take another version for it.

DROP TABLE IF EXISTS t_05979;
CREATE TABLE t_05979 (key UInt64, v UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_05979 SELECT number, number FROM numbers(100000);

-- Distributed aggregation cannot enforce a global max_rows_to_group_by, so pin it to 0.
SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_default_reader_bucket_count = 4,
    distributed_plan_max_rows_to_broadcast = 0, enable_parallel_replicas = 0, max_rows_to_group_by = 0,
    distributed_plan_check_worker_versions = 1;

SELECT 'local';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS make_distributed_plan = 0;

SELECT 'configured';
-- Without the fallback, so any other reason not to distribute fails the test.
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_configured', distributed_plan_fallback_to_local_execution = 0;

SELECT 'no version';
SYSTEM ENABLE FAILPOINT stateless_worker_report_no_plan_version;
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_no_version';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SYSTEM DISABLE FAILPOINT stateless_worker_report_no_plan_version;

SELECT 'previous release';
SYSTEM ENABLE FAILPOINT stateless_worker_report_previous_plan_version;
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS log_comment = '05979_previous_release';
SELECT count(), sum(v) FROM t_05979 WHERE v % 7 = 1 SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SYSTEM DISABLE FAILPOINT stateless_worker_report_previous_plan_version;

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log, text_log;

SELECT '-- configured: the workers have the version of this server, so the plan is written at it and distributes.';
SELECT '-- no version: a worker without a version is not used, so the query runs locally with the reason.';
SELECT '-- previous release: a worker of another release is not used, so the query runs locally with the reason.';
WITH
    initial AS
    (
        SELECT log_comment, query_id, ProfileEvents['DistributedPlanRemoteTasks'] > 0 AS distributed
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
            AND log_comment IN ('05979_configured', '05979_no_version', '05979_previous_release')
    ),
    lines AS
    (
        SELECT
            query_id,
            anyIf(extract(message, 'serialization version (\\d+)$'), message LIKE 'Writing the plan fragments at %') AS written_at,
            anyIf(extract(message, 'local execution: (.*)$'), message LIKE 'Cannot make a distributed query plan%') AS fallback_reason
        FROM system.text_log
        WHERE event_date >= yesterday() AND query_id IN (SELECT query_id FROM initial)
        GROUP BY query_id
    )
SELECT initial.log_comment AS case, initial.distributed AS distributed, lines.written_at AS written_at, lines.fallback_reason AS fallback_reason
FROM initial LEFT JOIN lines USING (query_id)
ORDER BY case;

DROP TABLE t_05979;
