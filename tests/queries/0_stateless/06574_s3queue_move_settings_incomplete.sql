-- Tags: no-fasttest, zookeeper, no-replicated-database, no-shared-catalog
-- Tag no-fasttest: the `S3Queue` table engine is not built in the fast test.
-- Tag zookeeper: the queue keeps the state of its files under `keeper_path` in Keeper.
-- Tag no-replicated-database: every host of the test cluster shares the `keeper_path`, so another
-- host can hold the only source object and the `SELECT`s below would post-process nothing.
-- Tag no-shared-catalog: with a shared catalog every `ALTER TABLE ... MODIFY SETTING` below becomes
-- a distributed DDL over the hosts of the test cluster and can outlast `distributed_ddl_task_timeout`.

-- Moving processed objects to another S3 bucket requires all three of `after_processing_move_uri`,
-- `after_processing_move_access_key_id` and `after_processing_move_secret_access_key`; a move inside
-- the same bucket requires `after_processing_move_prefix`
-- (docs/reference/engines/table-engines/integrations/s3queue.mdx, section `after_processing`).
-- `CREATE` and `ATTACH` check that the S3 triple is complete, but `ALTER TABLE ... MODIFY SETTING`
-- only checks the destination host, so an `ALTER` can leave an incomplete combination behind.
-- `ObjectStorageQueuePostProcessor::moveS3Objects` therefore checks the combination again for every
-- batch of processed objects and rejects each incomplete one with `BAD_ARGUMENTS`.
--
-- That check runs before any object is read, copied or removed, so the shared read-only fixture
-- `a.tsv` used as the source here is never modified. The Keeper commit happens after the
-- post-processing as well, so the object also stays unprocessed and the next `SELECT` sees it again.

-- Keep this file's DDL out of the AST fuzzer: a replayed `CREATE` is a second queue on the same
-- `keeper_path`, and a fuzzed `ALTER` can store a move destination that the next server start rejects.
SET ast_fuzzer_any_query = 0;
SET stream_like_engine_allow_direct_select = 1;

-- `commit_on_select` is what makes a plain `SELECT` commit the files it read and run the
-- `after_processing` action; `processing_threads_num = 1` and `after_processing_retries = 0` keep it
-- to one batch and one attempt, and the polling timeouts of one hour keep the background cycle out.
-- An `ObjectStorageQueue` path has to end with `/` or contain globs, so the single source object is
-- named with a one-element brace expansion.
CREATE TABLE q (c1 UInt8, c2 UInt8, c3 UInt8)
ENGINE = S3Queue(s3_conn, filename = 'a.{tsv}', format = 'TSV')
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06574',
         after_processing = 'move', after_processing_move_prefix = 'moved/',
         after_processing_retries = 0, processing_threads_num = 1, commit_on_select = 1,
         polling_min_timeout_ms = 3600000, polling_max_timeout_ms = 3600000;

-- 1. Only the access key id: an S3 destination is asked for, but neither the URI nor the secret.
ALTER TABLE q MODIFY SETTING after_processing_move_access_key_id = 'id_06574';
SELECT count() FROM q; -- { serverError BAD_ARGUMENTS }

-- 2. Only the secret access key.
ALTER TABLE q RESET SETTING after_processing_move_access_key_id;
ALTER TABLE q MODIFY SETTING after_processing_move_secret_access_key = 'key_06574';
SELECT count() FROM q; -- { serverError BAD_ARGUMENTS }

-- 3. Only the URI. The destination is never contacted, so nothing has to listen on it.
ALTER TABLE q RESET SETTING after_processing_move_secret_access_key;
ALTER TABLE q MODIFY SETTING after_processing_move_uri = 'http://localhost:1/test/dst_06574/';
SELECT count() FROM q; -- { serverError BAD_ARGUMENTS }

-- 4. URI and access key id, but no secret access key.
ALTER TABLE q MODIFY SETTING after_processing_move_access_key_id = 'id_06574';
SELECT count() FROM q; -- { serverError BAD_ARGUMENTS }

-- 5. No destination at all: `after_processing = 'move'` without an S3 destination and without a
-- prefix has nothing to move to. `CREATE` rejects that combination too, `RESET SETTING` does not.
ALTER TABLE q RESET SETTING after_processing_move_uri;
ALTER TABLE q RESET SETTING after_processing_move_access_key_id;
ALTER TABLE q RESET SETTING after_processing_move_prefix;
SELECT count() FROM q; -- { serverError BAD_ARGUMENTS }

-- Each of the five cases counted its one object as failed in the `after_processing` stage with
-- `BAD_ARGUMENTS`, so the batch was rejected as a whole every time.
SELECT sum(value) FROM system.dimensional_metrics
WHERE metric = 'object_storage_queue_failures_total'
  AND labels['database'] = currentDatabase() AND labels['table'] = 'q'
  AND labels['stage'] = 'after_processing' AND labels['error_code'] = 'BAD_ARGUMENTS';

DROP TABLE q SYNC;
