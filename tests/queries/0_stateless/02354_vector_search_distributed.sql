-- Tags: no-fasttest, no-parallel-replicas, shard

-- Both shards read the same data. With one local and one remote shard, each
-- nearest neighbour should appear twice before the global `LIMIT` is applied.
SET prefer_localhost_replica = 1;
SET distributed_push_down_limit = 1;
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS vectors_dist SYNC;
DROP TABLE IF EXISTS vectors_no_index SYNC;
DROP TABLE IF EXISTS vectors_local SYNC;

CREATE TABLE vectors_local
(
    id UInt32,
    vec Array(Float32),
    INDEX idx_l2 vec TYPE vector_similarity('hnsw', 'L2Distance', 2) GRANULARITY 2,
    INDEX idx_cosine vec TYPE vector_similarity('hnsw', 'cosineDistance', 2) GRANULARITY 2,
    INDEX idx_dot vec TYPE vector_similarity('hnsw', 'dotProduct', 2) GRANULARITY 2
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 3;

INSERT INTO vectors_local SELECT number, [number, 1] FROM numbers(1, 12);

-- `EXPLAIN` only shows the local index. Force the matching index at execution
-- time so a full scan on the remote shard also fails the test.
SELECT 'L2Distance';
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3
SETTINGS force_data_skipping_indices = 'idx_l2';

-- Post-filtering removes the two closest candidates on each shard.
SELECT 'L2Distance with WHERE';
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
WHERE id > 2
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3
SETTINGS
    force_data_skipping_indices = 'idx_l2',
    vector_search_filter_strategy = 'postfilter',
    vector_search_index_fetch_multiplier = 2;

SELECT 'cosineDistance';
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY cosineDistance(vec, [3., 1.])
LIMIT 3
SETTINGS force_data_skipping_indices = 'idx_cosine';

SELECT 'dotProduct DESC';
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY dotProduct(vec, [1., 1.]) DESC
LIMIT 3
SETTINGS force_data_skipping_indices = 'idx_dot';

-- A distance in the projection alone must not trigger vector search.
SELECT id, L2Distance(vec, [1., 1.])
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY id
LIMIT 3
SETTINGS force_data_skipping_indices = 'idx_l2'; -- { serverError INDEX_NOT_USED }

SELECT id, _distance
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3; -- { serverError ILLEGAL_COLUMN }

SELECT 'L2Distance without an index';
CREATE TABLE vectors_no_index ENGINE = MergeTree ORDER BY id AS SELECT * FROM vectors_local;

SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_no_index)
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3;

DROP TABLE vectors_no_index SYNC;

-- An `additional_result_filter` applies after the local top N. It must not
-- increase the number of neighbours fetched by the serialized plan.
SELECT 'Serialized plan with additional_result_filter';
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), vectors_local)
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3
SETTINGS
    serialize_query_plan = 1,
    force_data_skipping_indices = 'idx_l2',
    additional_result_filter = '1 = 1',
    vector_search_index_fetch_multiplier = 10,
    vector_search_with_rescoring = 0,
    query_plan_optimize_lazy_materialization = 0,
    log_comment = '02354_vector_search_distributed';

SYSTEM FLUSH LOGS query_log;

-- Each shard reads two of four marks. `SelectedMarks` is counted per shard,
-- unlike `SelectedRows`, which the initiator also sums from the progress packets
-- of the remote shard and may miss the last of them. Check that the worker
-- actually searched the index.
SELECT
    is_initial_query,
    ProfileEvents['SelectedMarks'],
    ProfileEvents['USearchSearchCount'] > 0
FROM system.query_log
WHERE type = 'QueryFinish'
    AND event_date >= yesterday() AND event_time >= now() - 600
    AND initial_query_id = (
        SELECT query_id
        FROM system.query_log
        WHERE current_database = currentDatabase()
            AND event_date >= yesterday() AND event_time >= now() - 600
            AND log_comment = '02354_vector_search_distributed'
            AND type = 'QueryFinish' AND is_initial_query
        ORDER BY event_time_microseconds DESC
        LIMIT 1
    )
ORDER BY is_initial_query DESC;

-- Both branches of the `Distributed` table are local (issue #106397).
CREATE TABLE vectors_dist AS vectors_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), vectors_local);

SELECT 'Distributed';
SELECT id
FROM vectors_dist
ORDER BY L2Distance(vec, [1., 1.])
LIMIT 3
SETTINGS force_data_skipping_indices = 'idx_l2';

DROP TABLE vectors_dist SYNC;
DROP TABLE vectors_local SYNC;
