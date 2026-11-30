-- Tags: no-fasttest, zookeeper, no-replicated-database
-- no-fasttest: the `S3Queue` engine is not built in the fast test.
-- zookeeper: the queue settings live in Keeper, and `ON CLUSTER` uses the distributed DDL queue.
-- no-replicated-database: ON CLUSTER is not allowed for a `Replicated` database.

-- An `ALTER ... ON CLUSTER` of a setting stored in Keeper must write it to Keeper, as a plain `ALTER` does,
-- or the table no longer matches Keeper when it is attached again.

-- A replayed `CREATE` would be a second queue on the same `keeper_path`.
SET ast_fuzzer_any_query = 0;
SET distributed_ddl_output_mode = 'none';
SET s3queue_migrate_old_metadata_to_buckets = 1;

CREATE TABLE u (x UInt64) ENGINE = S3Queue('http://localhost:11111/test/05961_u/', NOSIGN, 'CSV')
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/05961_u', processing_threads_num = 4;

ALTER TABLE u ON CLUSTER test_shard_localhost
    MODIFY SETTING after_processing = 'delete', tracked_files_limit = 7, tracked_file_ttl_sec = 60, processing_threads_num = 2;

SELECT JSONExtractString(value, 'after_processing'), JSONExtractUInt(value, 'tracked_files_limit'),
       JSONExtractUInt(value, 'tracked_files_ttl_sec'), JSONExtractUInt(value, 'processing_threads_num')
FROM system.zookeeper WHERE path = '/clickhouse/' || currentDatabase() || '/05961_u' AND name = 'metadata';

DETACH TABLE u;
ATTACH TABLE u;
SELECT name, value FROM system.s3_queue_settings
WHERE database = currentDatabase() AND table = 'u'
  AND name IN ('after_processing', 'tracked_files_limit', 'tracked_file_ttl_sec', 'processing_threads_num')
ORDER BY name;

CREATE TABLE o (x UInt64) ENGINE = S3Queue('http://localhost:11111/test/05961_o/', NOSIGN, 'CSV')
SETTINGS mode = 'ordered', buckets = 1, keeper_path = '/clickhouse/{database}/05961_o';

ALTER TABLE o ON CLUSTER test_shard_localhost MODIFY SETTING buckets = 2;

SELECT JSONExtractUInt(value, 'buckets')
FROM system.zookeeper WHERE path = '/clickhouse/' || currentDatabase() || '/05961_o' AND name = 'metadata';

DETACH TABLE o;
ATTACH TABLE o;
SELECT value FROM system.s3_queue_settings WHERE database = currentDatabase() AND table = 'o' AND name = 'buckets';

DROP TABLE o;
DROP TABLE u;
