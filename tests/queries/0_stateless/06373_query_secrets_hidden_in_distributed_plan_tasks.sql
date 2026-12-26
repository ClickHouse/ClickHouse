-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, and the tasks on a worker need the stateless worker configuration
--   (tests/config/config.d/distributed_query.xml), which a build without libraries does not have.

-- The values that a query hides in its messages are hidden also in the messages of the tasks of its distributed plan,
-- which run as queries of their own: on a worker, and in-process with `distributed_plan_execute_locally = 1`.
-- Every part of the values below that the masking of URLs does not hide contains the number of this test after a `K`,
-- which the text of the queries of this test never does. The checks match it with the regular expression `K0[6]373`:
-- the server log prints their conditions with the constants computed, and a concurrent run of this test counts that log.

-- The stress profile sets `ast_fuzzer_runs = 5`; a fuzzed re-run inherits `log_comment` and would win the lookup below.
SET ast_fuzzer_runs = 0;

DROP TABLE IF EXISTS t_secrets;
CREATE TABLE t_secrets (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_secrets VALUES (1);

-- The lookups below are bounded by the time this attempt started, so rows an earlier run left behind
-- cannot satisfy them when that run shared this database (`clickhouse-test --database`).
CREATE TEMPORARY TABLE start_ts AS (SELECT now() AS ts);

-- A plain value.
SELECT encrypt('aes-128-ecb', 'K06373_value_to_hide', '0123456789abcdef'), throwIf(x = 1, concat('echo K0', '6373_value_to_hide'))
FROM t_secrets FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 0, enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0,
    log_comment = '06373_worker_plain'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- A URL with a password and a token, which the masking of URLs hides, so the value is no longer whole in the message.
SELECT encrypt('aes-128-ecb', 'https://user:K06373_pw@host/a?token=K06373_token', '0123456789abcdef'),
    throwIf(x = 1, concat('echo https://user:K0', '6373_pw@host/a?token=K0', '6373_token'))
FROM t_secrets FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 0, enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0,
    log_comment = '06373_worker_url'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT encrypt('aes-128-ecb', 'K06373_value_to_hide', '0123456789abcdef'), throwIf(x = 1, concat('echo K0', '6373_value_to_hide'))
FROM t_secrets FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0,
    log_comment = '06373_in_process_plain'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT encrypt('aes-128-ecb', 'https://user:K06373_pw@host/a?token=K06373_token', '0123456789abcdef'),
    throwIf(x = 1, concat('echo https://user:K0', '6373_pw@host/a?token=K0', '6373_token'))
FROM t_secrets FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0,
    log_comment = '06373_in_process_url'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log, text_log;

-- Per case: the message of the exception of the query and of the tasks that failed on the `throwIf`, whether there
-- is such a task (without one, the messages would not be those of a task), and how many of these rows show a value.
-- A task row carries the worker's default database, so it is found through the initiator's id. The rows are read
-- locally rather than through a distributed reader.
WITH initiators AS
(
    SELECT log_comment AS name, argMax(query_id, event_time_microseconds) AS initiator, argMax(exception, event_time_microseconds) AS initiator_exception
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM start_ts)
        AND current_database = currentDatabase() AND is_initial_query AND type = 'ExceptionWhileProcessing'
        AND log_comment LIKE '06373\_%'
    GROUP BY log_comment
),
tasks AS
(
    SELECT initial_query_id, exception, exception_code
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM start_ts)
        AND is_initial_query = 0 AND initial_query_id IN (SELECT initiator FROM initiators WHERE initiator != '')
)
SELECT
    i.name,
    extract(any(i.initiator_exception), '(echo .*?): while executing'),
    arraySort(groupUniqArrayIf(extract(t.exception, '(echo .*?): while executing'), t.exception_code = 395)),
    countIf(t.exception_code = 395) > 0,
    match(any(i.initiator_exception), 'K0[6]373') + countIf(match(t.exception, 'K0[6]373'))
FROM initiators AS i
LEFT JOIN tasks AS t ON t.initial_query_id = i.initiator
GROUP BY i.name
ORDER BY i.name
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;

-- The server log: whether the tasks of each case logged their failure, and then the lines that show a value, of any
-- query or none (the line that logs the exception sent to the client has no query id).
WITH initiators AS
(
    SELECT log_comment AS name, argMax(query_id, event_time_microseconds) AS initiator
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM start_ts)
        AND current_database = currentDatabase() AND is_initial_query AND type = 'ExceptionWhileProcessing'
        AND log_comment LIKE '06373\_%'
    GROUP BY log_comment
)
SELECT i.name, countIf(l.level = 'Error') > 0
FROM initiators AS i
LEFT JOIN
(
    SELECT tasks.initial_query_id AS initial_query_id, lines.level AS level
    FROM system.text_log AS lines
    INNER JOIN system.query_log AS tasks ON lines.query_id = tasks.query_id
    WHERE lines.event_date >= yesterday() AND lines.event_time >= (SELECT ts FROM start_ts)
        AND tasks.event_date >= yesterday() AND tasks.event_time >= (SELECT ts FROM start_ts) AND tasks.is_initial_query = 0
) AS l ON l.initial_query_id = i.initiator
GROUP BY i.name
ORDER BY i.name
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;

SELECT 'text_log lines with a value', count()
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM start_ts)
    AND arrayExists(v -> match(v, 'K0[6]373'), [message, value1, value2, value3, value4, value5, value6, value7, value8, value9, value10])
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;

DROP TABLE t_secrets;
