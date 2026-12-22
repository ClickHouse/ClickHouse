-- Tags: no-fasttest, zookeeper
-- no-fasttest: the `S3Queue` table engine is not built in the fast test.
-- zookeeper: the test rewrites the queue metadata in keeper.

-- Versions before 24.6 did not write `last_processed_file` to the queue metadata in keeper, and versions before 24.9
-- wrote it empty, whatever `last_processed_path` was. Such a queue must still attach after an upgrade.
-- The tables live in a Memory database, whose tables a restart never loads.

-- Keep the keeper rewrites and DDL out of the AST fuzzer: a fuzzed rewrite can leave a `metadata` node that is not JSON,
-- and a replayed `CREATE` is another queue on the same `keeper_path`.
SET ast_fuzzer_any_query = 0;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
USE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE q_path (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06964/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, last_processed_path = '06964/b.csv',
         keeper_path = '/clickhouse/{database}/06964';

SELECT 'pointer before', JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/06964' AND name = 'processed';

-- The metadata as 24.5 wrote it: no `last_processed_file`.
DETACH TABLE q_path;
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/06964', 'metadata',
'{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":1,"s3queue_total_shards_num":1,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
ATTACH TABLE q_path;

-- The metadata as 24.6 - 24.8 wrote it: an empty `last_processed_file`.
DETACH TABLE q_path;
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/06964', 'metadata',
'{"after_processing":"keep","buckets":0,"columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","last_processed_file":"","mode":"ordered","processing_threads_num":1,"tracked_file_ttl_sec":0,"tracked_files_limit":1000}';
ATTACH TABLE q_path;

-- Attaching rewrote the metadata, it still attaches.
DETACH TABLE q_path;
ATTACH TABLE q_path;

SELECT 'pointer after', JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/06964' AND name = 'processed';

-- A path stored in keeper is still compared.
CREATE TABLE q_stored (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06964_stored/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, last_processed_path = '06964_stored/b.csv',
         keeper_path = '/clickhouse/{database}/06964_stored';
CREATE TABLE q_other (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06964_stored/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, last_processed_path = '06964_stored/c.csv',
         keeper_path = '/clickhouse/{database}/06964_stored'; -- { serverError METADATA_MISMATCH }

DROP TABLE q_stored;
DROP TABLE q_path;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
