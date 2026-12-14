-- Tags: no-fasttest
-- no-fasttest: needs the stateless worker endpoint of the test configuration.

-- A worker task carries `compatibility` set to the initiator's release, so a newer worker resets the defaults changed after it.
-- A `compatibility` that the user sets is sent as it is, unless it is empty or newer than the release, which resets nothing on a newer worker.

CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number FROM numbers(100000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_cascades_optimizer = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_reader_bucket_count = 2, max_rows_to_group_by = 0;
-- A fuzzed rerun would add queries under the same `log_comment`.
SET ast_fuzzer_runs = 0;

SELECT sum(k) FROM t SETTINGS log_comment = '05979_release';
SELECT sum(k) FROM t SETTINGS compatibility = '26.11', log_comment = '05979_user_compatibility';
SELECT sum(k) FROM t SETTINGS compatibility = '99.1', log_comment = '05979_future_compatibility';
SELECT sum(k) FROM t SETTINGS compatibility = '', log_comment = '05979_empty_compatibility';

SYSTEM FLUSH LOGS query_log;
-- Read `system.query_log` locally: a merge of it can remove a part that the coordinator gave to a worker.
SET make_distributed_plan = 0;

SELECT '-- empty_compatibility, future_compatibility: the tasks ran and carry the release of this server instead of the compatibility of the query.';
SELECT '-- release: the tasks ran and carry the release of this server, the initiator itself has no compatibility.';
SELECT '-- user_compatibility: the tasks ran and carry the compatibility of the query, 26.11.';
SELECT
    q.log_comment,
    count() > 0 AS tasks_ran,
    any(q.initiator_compatibility) AS initiator_compatibility,
    groupUniqArray(f.Settings['compatibility']) = [arrayStringConcat(arraySlice(splitByChar('.', version()), 1, 2), '.')] AS sent_is_this_release,
    -- The release of this server is not printed, so the reference does not change with every release.
    if(q.log_comment = '05979_user_compatibility', arrayStringConcat(groupUniqArray(f.Settings['compatibility']), ','), '') AS sent_by_user
FROM
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS initiator_id, argMax(Settings['compatibility'], event_time_microseconds) AS initiator_compatibility
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND query_id = initial_query_id
        AND log_comment IN ('05979_release', '05979_user_compatibility', '05979_future_compatibility', '05979_empty_compatibility')
    GROUP BY log_comment
) AS q
INNER JOIN system.query_log AS f ON f.initial_query_id = q.initiator_id
WHERE f.event_date >= yesterday() AND f.type = 'QueryFinish' AND f.query_id != f.initial_query_id
GROUP BY q.log_comment
ORDER BY q.log_comment
FORMAT TSVWithNames;
