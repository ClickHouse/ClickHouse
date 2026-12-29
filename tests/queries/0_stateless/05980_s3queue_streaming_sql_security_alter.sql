-- Tags: no-fasttest, zookeeper, no-replicated-database
-- no-fasttest: the `S3Queue` engine is not built in the fast test.
-- no-replicated-database: a `Replicated` database rejects an `ALTER` that mixes `MODIFY SETTING` (replicated) with
-- `MODIFY SQL SECURITY` (not replicated) with its own error before the streaming engine's check is reached.

-- `S3Queue` supports `MODIFY SQL SECURITY` in an `ALTER` of its own, besides `MODIFY SETTING`. The rest of the
-- `SQL SECURITY` of a table of a streaming engine is checked in `05978_filelog_streaming_sql_security`.

DROP TABLE IF EXISTS t_queue;

CREATE TABLE t_queue (a String)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t_queue/*', NOSIGN, 'CSV')
SETTINGS mode = 'unordered' SQL SECURITY INVOKER;

ALTER TABLE t_queue MODIFY SQL SECURITY DEFINER, MODIFY SETTING loading_retries = 3; -- { serverError SUPPORT_IS_DISABLED }

ALTER TABLE t_queue MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER;
SELECT create_table_query LIKE '%SQL SECURITY DEFINER%' FROM system.tables WHERE database = currentDatabase() AND name = 't_queue';

ALTER TABLE t_queue MODIFY SETTING loading_retries = 3;
SELECT create_table_query LIKE '%loading_retries = 3%' FROM system.tables WHERE database = currentDatabase() AND name = 't_queue';

ALTER TABLE t_queue MODIFY SQL SECURITY INVOKER;
SELECT create_table_query LIKE '%SQL SECURITY INVOKER%' FROM system.tables WHERE database = currentDatabase() AND name = 't_queue';

DROP TABLE t_queue;
