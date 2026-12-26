-- Tags: no-fasttest, zookeeper
-- no-fasttest: the `S3Queue` engine is not built in the fast test.

-- The `idle_unregister_threshold_ms` setting has a default of 5000, can be set at creation,
-- and can be changed with `ALTER TABLE ... MODIFY SETTING` in every mode.

DROP TABLE IF EXISTS t_idle_default;
DROP TABLE IF EXISTS t_idle_unordered;
DROP TABLE IF EXISTS t_idle_ordered;

CREATE TABLE t_idle_default (a String)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t_idle_default/*', NOSIGN, 'CSV')
SETTINGS mode = 'unordered';

CREATE TABLE t_idle_unordered (a String)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t_idle_unordered/*', NOSIGN, 'CSV')
SETTINGS mode = 'unordered', idle_unregister_threshold_ms = 0;

CREATE TABLE t_idle_ordered (a String)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t_idle_ordered/*', NOSIGN, 'CSV')
SETTINGS mode = 'ordered', idle_unregister_threshold_ms = 60000;

SELECT table, value, changed, alterable
FROM system.s3_queue_settings
WHERE database = currentDatabase() AND name = 'idle_unregister_threshold_ms'
ORDER BY table;

ALTER TABLE t_idle_unordered MODIFY SETTING idle_unregister_threshold_ms = 12345;
ALTER TABLE t_idle_ordered MODIFY SETTING idle_unregister_threshold_ms = 0;

SELECT table, value
FROM system.s3_queue_settings
WHERE database = currentDatabase() AND name = 'idle_unregister_threshold_ms'
ORDER BY table;

DROP TABLE t_idle_default;
DROP TABLE t_idle_unordered;
DROP TABLE t_idle_ordered;
