-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: the NATS engine is not available in a build without libraries.

-- A NATS address may have no scheme, or one that is not valid: its credentials are hidden in the errors that reject it.
CREATE TABLE t_nats_scheme (x String) ENGINE = NATS SETTINGS nats_url = '1nats://user:SECRET_06018_1@localhost:4222', nats_subjects = 's', nats_format = 'TSV'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nats_credentials (x String) ENGINE = NATS SETTINGS nats_url = 'user:SECRET_06018_2\x01@localhost:4222', nats_subjects = 's', nats_format = 'TSV'; -- { serverError BAD_ARGUMENTS }

SYSTEM FLUSH LOGS query_log;

SELECT extract(exception, 'NATS address \'[^\']*\'')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND query LIKE '%CREATE TABLE t\_nats\_%'
ORDER BY event_time_microseconds;
