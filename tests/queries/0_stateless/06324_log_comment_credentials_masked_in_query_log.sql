-- Credentials in `log_comment` are masked in `system.query_log` as in the query text that sets them: in the
-- `log_comment` column and in the `Settings` column. `query_masking_rules` apply to both columns too, as to
-- the query text: the test server hides `TOPSECRET.TOPSECRET`.

SELECT 1 SETTINGS log_comment = 'see https://user:K06324PASSWORD@host/path', log_query_settings = 1 FORMAT Null;
SELECT 1 SETTINGS log_comment = 'see TOPSECRET=TOPSECRET', log_query_settings = 1 FORMAT Null;

-- A query that the `QueryRunner` engine runs on a cluster, logged by the engine.
CREATE TABLE runner (query String, settings Map(String, String)) ENGINE = QueryRunner SETTINGS cluster = 'test_shard_localhost', mode = 'synchronous';
INSERT INTO runner SELECT concat('SELECT \'', currentDatabase(), '\''), map('log_comment', 'runner https://user:K06324PASSWORD@host/path', 'log_queries', '1', 'log_query_settings', '1');
DROP TABLE runner;

SYSTEM FLUSH LOGS query_log;

SELECT type, log_comment, Settings['log_comment']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment LIKE 'see https://%'
ORDER BY event_time_microseconds, type;

SELECT type, log_comment, Settings['log_comment']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment LIKE 'see [hidden]%'
ORDER BY event_time_microseconds, type;

SELECT type, log_comment, Settings['log_comment']
FROM system.query_log
WHERE event_date >= yesterday() AND query = concat('SELECT \'', currentDatabase(), '\'') AND log_comment LIKE 'runner %' AND is_internal
ORDER BY event_time_microseconds, type;
