-- Tags: no-fasttest
-- no-fasttest: needs the stateless worker endpoint of the test configuration.

-- Every task of a distributed plan carries the formats version of its data: the newest one by default, or the one of
-- `distributed_execution_formats_version`. An unknown version fails the query. Tasks that run in the initiator
-- (`distributed_plan_execute_locally`) take it from the task too.

CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number FROM numbers(100000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_cascades_optimizer = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_reader_bucket_count = 2, max_rows_to_group_by = 0;
-- A fuzzed rerun would add queries under the same `log_comment`.
SET ast_fuzzer_runs = 0;

SELECT sum(k) FROM t SETTINGS log_comment = '06057_default';
SELECT sum(k) FROM t SETTINGS distributed_execution_formats_version = 1, log_comment = '06057_version_1';
SELECT sum(k) FROM t SETTINGS distributed_execution_formats_version = 1000; -- { serverError BAD_ARGUMENTS }
SELECT sum(k) FROM t SETTINGS distributed_plan_execute_locally = 1, distributed_execution_formats_version = 1, log_comment = '06057_local_version_1';

-- Keep one value per part so that an empty string crosses the exchange as a whole aggregate state.
CREATE TABLE t_concat (s String) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t_concat;
INSERT INTO t_concat VALUES ('');
INSERT INTO t_concat VALUES ('x');

-- The merge order is unspecified. Both values must survive either exchange.
SELECT arraySort(splitByChar(',', groupConcat(',')(s))) FROM t_concat SETTINGS distributed_plan_force_exchange_kind = 'Streaming';
SELECT arraySort(splitByChar(',', groupConcat(',')(s))) FROM t_concat SETTINGS distributed_plan_force_exchange_kind = 'Persisted';
DROP TABLE t_concat;

SYSTEM FLUSH LOGS query_log, text_log;
-- Read `system.query_log` locally: a merge of it can remove a part that the coordinator gave to a worker.
SET make_distributed_plan = 0;

SELECT '-- default: the tasks ran and carry the newest version, 3.';
SELECT '-- version_1: the tasks ran and carry version 1.';
SELECT
    q.log_comment,
    count() > 0 AS tasks_ran,
    arrayStringConcat(groupUniqArray(f.Settings['distributed_execution_formats_version']), ',') AS sent_version
FROM
(
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS initiator_id
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND query_id = initial_query_id AND log_comment IN ('06057_default', '06057_version_1')
    GROUP BY log_comment
) AS q
INNER JOIN system.query_log AS f ON f.initial_query_id = q.initiator_id
WHERE f.event_date >= yesterday() AND f.type = 'QueryFinish' AND f.query_id != f.initial_query_id
GROUP BY q.log_comment
ORDER BY q.log_comment
FORMAT TSVWithNames;

-- A task logs the formats version it uses; the settings of a task in the initiator are those of the query, so they do not show it.
SELECT '-- local_version_1: the tasks ran in the initiator and use version 1.';
SELECT
    count() > 0 AS tasks_ran,
    arrayStringConcat(groupUniqArray(extract(message, 'formats version (\\d+)')), ',') AS used_version
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
    AND message LIKE 'Task % reads and writes the exchanged data in formats version %'
    AND query_id IN
    (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_id != initial_query_id
            AND initial_query_id IN
            (
                SELECT query_id FROM system.query_log
                WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
                    AND query_id = initial_query_id AND log_comment = '06057_local_version_1'
            )
    )
FORMAT TSVWithNames;

DROP TABLE t;
