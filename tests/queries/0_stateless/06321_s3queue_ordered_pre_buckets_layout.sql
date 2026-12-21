-- Tags: no-fasttest, zookeeper, no-replicated-database, no-shared-catalog
-- no-fasttest: the `S3Queue` table engine is not built in the fast test.
-- zookeeper: the test writes the Keeper state of its queues.
-- no-replicated-database: `DETACH TABLE` is not allowed there, and the other replicas would load the same queues.
-- no-shared-catalog: `DETACH` and `ATTACH` become distributed DDL, and the other servers would load the same queues.

-- Versions 24.2-24.5 kept an Ordered queue with more than one processing id without the `buckets` node: the pointer
-- of id `sipHash64(path) % (s3queue_total_shards_num * s3queue_processing_threads_num)` in `processed/<id>`, or one
-- pointer of the whole queue in `processed` when there is only one id. Each queue below is created with one
-- processing thread (no `buckets` node), detached, given the Keeper state such a version leaves, and attached
-- again from its stored definition, the way an upgraded server loads it.

-- A replayed CREATE would be a second queue on the same `keeper_path`.
SET ast_fuzzer_any_query = 0;

-- 1. `s3queue_processing_threads_num = 4`, the default `s3queue_total_shards_num = 1`: bucket `b` is id `b`.
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/06321_ids/f{_partition_id}.csv', format = CSV)
PARTITION BY leftPad(toString(number), 2, '0')
SELECT number FROM numbers(12)
SETTINGS s3_truncate_on_insert = 1;

CREATE TABLE q_ids (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_ids/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_ids';

DETACH TABLE q_ids;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_ids', 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":4,"s3queue_total_shards_num":1,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_ids/shards', 'shard0', '';

-- The pointer of id `i` is its last file with a number up to the cut of the id, a different cut for each id.
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_ids/processed', toString(id),
       '{"file_path":"' || max(key) || '","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}'
FROM
(
    SELECT number, '06321_ids/f' || leftPad(toString(number), 2, '0') || '.csv' AS key, sipHash64(key) % 4 AS id
    FROM numbers(12)
)
WHERE number <= [2, 4, 6, 8][id + 1]
GROUP BY id;

ATTACH TABLE q_ids;

SELECT 'ids / processed', name, JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_ids/processed' ORDER BY name;
SELECT 'ids / buckets', name FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_ids/buckets' ORDER BY name;
SELECT 'ids / pointers are the ids',
    (SELECT groupArray((name, value)) FROM (SELECT name, value FROM system.zookeeper
        WHERE path = '/clickhouse/' || currentDatabase() || '/q_ids/processed' ORDER BY name))
    = (SELECT groupArray((bucket, value)) FROM (SELECT splitByChar('/', path)[-1] AS bucket, value FROM system.zookeeper
        WHERE path IN ('/clickhouse/' || currentDatabase() || '/q_ids/buckets/0', '/clickhouse/' || currentDatabase() || '/q_ids/buckets/1',
                       '/clickhouse/' || currentDatabase() || '/q_ids/buckets/2', '/clickhouse/' || currentDatabase() || '/q_ids/buckets/3')
            AND name = 'processed' ORDER BY bucket));

-- Loading the migrated queue again changes nothing.
DETACH TABLE q_ids;
ATTACH TABLE q_ids;
SELECT 'ids / pointers after reload', splitByChar('/', path)[-1] AS bucket, JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path IN ('/clickhouse/' || currentDatabase() || '/q_ids/buckets/0', '/clickhouse/' || currentDatabase() || '/q_ids/buckets/1',
               '/clickhouse/' || currentDatabase() || '/q_ids/buckets/2', '/clickhouse/' || currentDatabase() || '/q_ids/buckets/3')
    AND name = 'processed'
ORDER BY bucket;

-- The queue reads exactly the files after the cut of their id.
SELECT 'ids / read', groupArraySorted(12)(a) FROM q_ids SETTINGS stream_like_engine_allow_direct_select = 1;
SELECT 'ids / read is expected', groupArraySorted(12)(a) = (
    SELECT groupArraySorted(12)(number) FROM
    (
        SELECT number, sipHash64('06321_ids/f' || leftPad(toString(number), 2, '0') || '.csv') % 4 AS id
        FROM numbers(12)
    )
    WHERE number > [2, 4, 6, 8][id + 1])
FROM q_ids SETTINGS stream_like_engine_allow_direct_select = 1;

-- 2. `s3queue_total_shards_num = 2`, `s3queue_processing_threads_num = 2`: bucket `b` has the files of ids `b` and
-- `b + 2`, so it gets the smaller of their pointers, and none when one of them has processed nothing. The number of
-- shards in the metadata wins over the one of the table (those versions refused a table with another number).
CREATE TABLE q_shards (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_shards/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_shards',
         s3queue_current_shard_num = 0, s3queue_total_shards_num = 1;

DETACH TABLE q_shards;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_shards', 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":2,"s3queue_total_shards_num":2,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_shards/processed', toString(id),
       '{"file_path":"' || file_path || '","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}'
FROM values('id UInt8, file_path String', (0, '06321_shards/b.csv'), (1, '06321_shards/c.csv'), (2, '06321_shards/a.csv'));

ATTACH TABLE q_shards;

SELECT 'shards / buckets', name FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_shards/buckets' ORDER BY name;
SELECT 'shards / bucket 0', count(), max(JSONExtractString(value, 'file_path')) FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_shards/buckets/0' AND name = 'processed';
SELECT 'shards / bucket 1', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_shards/buckets/1' AND name = 'processed';

-- 3. `s3queue_total_shards_num = 0` with `s3queue_processing_threads_num = 4` is one id: the pointer of the queue in
-- `processed` goes to every bucket.
CREATE TABLE q_zero (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_zero/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_zero';

DETACH TABLE q_zero;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_zero', 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":4,"s3queue_total_shards_num":0,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_zero', 'processed',
       '{"file_path":"06321_zero/q.csv","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}';

ATTACH TABLE q_zero;

SELECT 'zero / processed', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_zero' AND name = 'processed';
SELECT 'zero / pointers', splitByChar('/', path)[-1] AS bucket, JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path IN ('/clickhouse/' || currentDatabase() || '/q_zero/buckets/0', '/clickhouse/' || currentDatabase() || '/q_zero/buckets/1',
               '/clickhouse/' || currentDatabase() || '/q_zero/buckets/2', '/clickhouse/' || currentDatabase() || '/q_zero/buckets/3')
    AND name = 'processed'
ORDER BY bucket;

-- A queue that has processed nothing yet has only the empty `processed`, where a server of those versions still
-- creates the pointers of its ids: the buckets are created, with no pointer, and `processed` is kept.
CREATE TABLE q_empty (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_empty/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_empty';

DETACH TABLE q_empty;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_empty', 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":4,"s3queue_total_shards_num":1,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_empty', 'processed', '';

ATTACH TABLE q_empty;

SELECT 'empty / buckets', name FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_empty/buckets' ORDER BY name;
SELECT 'empty / pointers', count() FROM system.zookeeper
WHERE path IN ('/clickhouse/' || currentDatabase() || '/q_empty/buckets/0', '/clickhouse/' || currentDatabase() || '/q_empty/buckets/1',
               '/clickhouse/' || currentDatabase() || '/q_empty/buckets/2', '/clickhouse/' || currentDatabase() || '/q_empty/buckets/3')
    AND name = 'processed';
SELECT 'empty / processed', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_empty' AND name = 'processed';

-- 4. A later version rewrote the metadata (it has `buckets` and no `s3queue_total_shards_num`), so only a table that
-- 24.2-24.5 created knows the number of shards: they wrote `s3queue_current_shard_num` into its definition.
CREATE TABLE q_definition (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_definition/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_definition',
         s3queue_current_shard_num = 0, s3queue_total_shards_num = 2;

DETACH TABLE q_definition;

INSERT INTO system.zookeeper (path, name, value)
SELECT path, name, replaceOne(value, '"processing_threads_num":1', '"processing_threads_num":2') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_definition' AND name = 'metadata';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_definition/processed', toString(id),
       '{"file_path":"' || file_path || '","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}'
FROM values('id UInt8, file_path String', (0, '06321_definition/b.csv'), (1, '06321_definition/c.csv'), (2, '06321_definition/a.csv'));

ATTACH TABLE q_definition;

SELECT 'definition / bucket 0', count(), max(JSONExtractString(value, 'file_path')) FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_definition/buckets/0' AND name = 'processed';
SELECT 'definition / bucket 1', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_definition/buckets/1' AND name = 'processed';

-- Without such a table the number of ids is unknown, also when only ids below `processing_threads_num` have a
-- pointer (ids 2 and 3 may not have processed anything yet): a new table is refused, and nothing is migrated.
CREATE TABLE q_unknown_holder (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_unknown/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_unknown';

DETACH TABLE q_unknown_holder;

INSERT INTO system.zookeeper (path, name, value)
SELECT path, name, replaceOne(value, '"processing_threads_num":1', '"processing_threads_num":2') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_unknown' AND name = 'metadata';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_unknown/processed', toString(id),
       '{"file_path":"' || file_path || '","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}'
FROM values('id UInt8, file_path String', (0, '06321_unknown/b.csv'), (1, '06321_unknown/c.csv'));

CREATE TABLE q_unknown (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_unknown/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 2, keeper_path = '/clickhouse/{database}/q_unknown'; -- { serverError METADATA_MISMATCH }

-- A new table is not one of those versions, whatever number of shards it names.
CREATE TABLE q_unknown_spoof (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_unknown/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 2, keeper_path = '/clickhouse/{database}/q_unknown',
         s3queue_current_shard_num = 0, s3queue_total_shards_num = 1; -- { serverError METADATA_MISMATCH }

SELECT 'unknown / buckets', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_unknown' AND name = 'buckets';

-- The stored table still loads.
ATTACH TABLE q_unknown_holder;
SELECT 'unknown / stored table loaded', count() FROM system.tables WHERE database = currentDatabase() AND name = 'q_unknown_holder';

-- 5. `s3queue_total_shards_num = 2` with one processing thread is one bucket, which keeps its pointer in `processed`:
-- it gets the smaller pointer of the two ids, and an empty pointer (nothing processed) when one of them has processed
-- nothing.
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/06321_one/{_partition_id}.csv', format = CSV)
PARTITION BY ['a', 'b', 'c'][number]
SELECT number FROM numbers(1, 3)
SETTINGS s3_truncate_on_insert = 1;
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/06321_one_sparse/{_partition_id}.csv', format = CSV)
PARTITION BY ['a', 'b', 'c'][number]
SELECT number FROM numbers(1, 3)
SETTINGS s3_truncate_on_insert = 1;

CREATE TABLE q_one (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_one/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_one';
CREATE TABLE q_one_sparse (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_one_sparse/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_one_sparse';

DETACH TABLE q_one;
DETACH TABLE q_one_sparse;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/' || queue, 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":1,"s3queue_total_shards_num":2,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}'
FROM values('queue String', 'q_one', 'q_one_sparse');
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/' || queue, 'processed', '' FROM values('queue String', 'q_one', 'q_one_sparse');
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/' || queue || '/processed', toString(id),
       '{"file_path":"' || file_path || '","last_exception":"","last_processed_timestamp":0,"processing_id":"","retries":0}'
FROM values('queue String, id UInt8, file_path String',
    ('q_one', 0, '06321_one/b.csv'), ('q_one', 1, '06321_one/a.csv'), ('q_one_sparse', 0, '06321_one_sparse/b.csv'));

ATTACH TABLE q_one;
ATTACH TABLE q_one_sparse;

SELECT 'one / processed', JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_one' AND name = 'processed';
SELECT 'one / buckets', count() FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_one' AND name = 'buckets';
SELECT 'one sparse / processed', JSONExtractString(value, 'file_path') = '' AND value != '' FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_one_sparse' AND name = 'processed';
SELECT 'one / read', groupArraySorted(10)(a) FROM q_one SETTINGS stream_like_engine_allow_direct_select = 1;
SELECT 'one sparse / read', groupArraySorted(10)(a) FROM q_one_sparse SETTINGS stream_like_engine_allow_direct_select = 1;

-- 6. A queue of those versions with one processing id that processed nothing keeps the empty `processed` it created.
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/06321_unsharded/{_partition_id}.csv', format = CSV)
PARTITION BY ['a', 'b'][number]
SELECT number FROM numbers(1, 2)
SETTINGS s3_truncate_on_insert = 1;

CREATE TABLE q_unsharded (a UInt32)
ENGINE = S3Queue('http://localhost:11111/test/06321_unsharded/*.csv', NOSIGN, CSV)
SETTINGS mode = 'ordered', processing_threads_num = 1, keeper_path = '/clickhouse/{database}/q_unsharded', commit_on_select = 1;

DETACH TABLE q_unsharded;

INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_unsharded', 'metadata',
       '{"after_processing":"keep","columns":"columns format version: 1\\n1 columns:\\n`a` UInt32\\n","format_name":"CSV","mode":"ordered","s3queue_processing_threads_num":1,"s3queue_total_shards_num":1,"s3queue_tracked_file_ttl_sec":0,"s3queue_tracked_files_limit":1000}';
INSERT INTO system.zookeeper (path, name, value)
SELECT '/clickhouse/' || currentDatabase() || '/q_unsharded', 'processed', '';

ATTACH TABLE q_unsharded;

SELECT 'unsharded / processed', JSONExtractString(value, 'file_path') = '' AND value != '' FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_unsharded' AND name = 'processed';
SELECT 'unsharded / read', groupArraySorted(10)(a) FROM q_unsharded SETTINGS stream_like_engine_allow_direct_select = 1;
SELECT 'unsharded / processed after read', JSONExtractString(value, 'file_path') FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/q_unsharded' AND name = 'processed';

DROP TABLE q_ids;
DROP TABLE q_shards;
DROP TABLE q_zero;
DROP TABLE q_empty;
DROP TABLE q_definition;
DROP TABLE q_unknown_holder;
DROP TABLE q_one;
DROP TABLE q_one_sparse;
DROP TABLE q_unsharded;
