-- Tags: no-fasttest
-- https://github.com/ClickHouse/ClickHouse/issues/143445
-- A queue table of an older version can have no `SETTINGS` clause. It is attached with its defaults, which are shown as not changed.

ATTACH TABLE s3queue_no_settings_clause (x UInt64) ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/s3queue_no_settings_clause/', NOSIGN, 'CSV');

SELECT count() > 0, countIf(changed) FROM system.s3_queue_settings WHERE database = currentDatabase() AND table = 's3queue_no_settings_clause';
SELECT value FROM system.s3_queue_settings WHERE database = currentDatabase() AND table = 's3queue_no_settings_clause' AND name = 'mode';

DROP TABLE s3queue_no_settings_clause;
