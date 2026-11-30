-- Tags: no-fasttest, zookeeper, no-shared-catalog
-- no-fasttest: the `S3Queue` table engine is not built in the fast test.
-- zookeeper: the settings of the queue are stored in Keeper.
-- no-shared-catalog: with a shared catalog each `ALTER TABLE ... MODIFY SETTING` becomes a distributed DDL.

-- `ALTER TABLE ... MODIFY SETTING` of one table changes the settings of the queue in Keeper, but not the definitions of
-- the other tables on the same `keeper_path`. Such a table is attached with the settings from Keeper, as at server
-- start, while a new definition must match Keeper.

-- A replayed CREATE would be another queue on the same `keeper_path`.
SET ast_fuzzer_any_query = 0;
SET s3queue_migrate_old_metadata_to_buckets = 1;

CREATE TABLE q (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_q/', 'username', 'password', CSV)
SETTINGS mode = 'ordered', buckets = 1, last_processed_path = 'a.csv', keeper_path = '/clickhouse/{database}/q';
CREATE TABLE peer (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_q/', 'username', 'password', CSV)
SETTINGS mode = 'ordered', buckets = 1, last_processed_path = 'a.csv', keeper_path = '/clickhouse/{database}/q';

ALTER TABLE peer MODIFY SETTING buckets = 2;

DETACH TABLE q;
DETACH TABLE peer;
-- Loads alone, so its metadata is built from its own definition and Keeper.
ATTACH TABLE q;
SELECT 'attached', value FROM system.s3_queue_settings
WHERE database = currentDatabase() AND table = 'q' AND name = 'buckets';

-- The definition of `q`, and of `q` with another `buckets`: a new definition must match Keeper.
CREATE TABLE q_one (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_q/', 'username', 'password', CSV)
SETTINGS mode = 'ordered', buckets = 1, last_processed_path = 'a.csv', keeper_path = '/clickhouse/{database}/q'; -- { serverError METADATA_MISMATCH }
CREATE TABLE q_three (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_q/', 'username', 'password', CSV)
SETTINGS mode = 'ordered', buckets = 3, last_processed_path = 'a.csv', keeper_path = '/clickhouse/{database}/q'; -- { serverError METADATA_MISMATCH }

ALTER TABLE q MODIFY SETTING buckets = 2;
SELECT 'persisted', extract(create_table_query, 'buckets = (\\d+)') FROM system.tables
WHERE database = currentDatabase() AND name = 'q';

ATTACH TABLE peer;
DROP TABLE peer;
DROP TABLE q;

CREATE TABLE u (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_u/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/u';
CREATE TABLE u_peer (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_u/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/u';

ALTER TABLE u_peer MODIFY SETTING after_processing = 'delete', tracked_files_limit = 7, tracked_file_ttl_sec = 60;

DETACH TABLE u;
DETACH TABLE u_peer;
ATTACH TABLE u;
SELECT name, value FROM system.s3_queue_settings
WHERE database = currentDatabase() AND table = 'u' AND name IN ('after_processing', 'tracked_files_limit', 'tracked_file_ttl_sec')
ORDER BY name;

-- The definition of `u`: a new definition must match Keeper.
CREATE TABLE u_new (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_u/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/u'; -- { serverError METADATA_MISMATCH }

ATTACH TABLE u_peer;
DROP TABLE u_peer;
DROP TABLE u;

-- A table is still refused when Keeper differs in a setting that needs a setting of each table (`tag` and `move` need
-- the tag or the destination) or that `ALTER` cannot change (`tracked_files_limit` of an `ordered` queue). A table that
-- fails to attach cannot be detached again in a `Replicated` database, so this uses an `Atomic` one, and `PERMANENTLY`
-- keeps a refused table out of the next server start.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_t/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/t';
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_peer (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_t/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/t';
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t PERMANENTLY;
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_peer MODIFY SETTING after_processing = 'tag', after_processing_tag_key = 'k', after_processing_tag_value = 'v';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t; -- { serverError METADATA_MISMATCH }

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.o (x UInt64)
ENGINE = S3Queue('http://localhost:11111/test/05816_o/', 'username', 'password', CSV)
SETTINGS mode = 'ordered', keeper_path = '/clickhouse/{database}/o';
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.o PERMANENTLY;
INSERT INTO system.zookeeper (name, path, value) SELECT name, path, replaceOne(value, '"tracked_files_limit":1000', '"tracked_files_limit":7')
FROM system.zookeeper WHERE path = '/clickhouse/' || currentDatabase() || '_1/o' AND name = 'metadata';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.o; -- { serverError METADATA_MISMATCH }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
