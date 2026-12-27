-- Tags: no-parallel-replicas
-- A nullable `parallel_replicas_custom_key` would make the filter `NULL` for the rows with a `NULL` key, so no
-- replica would read them. Such a key is rejected, also when it resolves only against the table expression.

DROP TABLE IF EXISTS tck;
DROP TABLE IF EXISTS tck_dist;
CREATE TABLE tck (x Nullable(UInt32), v UInt32, a Nullable(UInt32) ALIAS x) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tck VALUES (1, 10), (2, 20), (NULL, 30), (4, 40);

SELECT count() FROM tck SETTINGS max_parallel_replicas = 2, allow_experimental_parallel_reading_from_replicas = 1,
    parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'tck.x',
    parallel_replicas_count = 2, parallel_replica_offset = 0, parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }

SELECT count() FROM tck SETTINGS max_parallel_replicas = 2, allow_experimental_parallel_reading_from_replicas = 1,
    parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'CAST(tck.x AS UInt32)', cast_keep_nullable = 1,
    parallel_replicas_count = 2, parallel_replica_offset = 1, parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }

-- The replicas of a cluster get the filter as an ordinary `WHERE` condition, so the initiator rejects the key.
SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1;
SET max_parallel_replicas = 3;
SET parallel_replicas_mode = 'custom_key_sampling';
-- Parallel replicas with a custom key are not implemented with `serialize_query_plan`.
SET serialize_query_plan = 0;

CREATE TABLE tck_dist AS tck ENGINE = Distributed(test_cluster_one_shard_three_replicas_localhost, currentDatabase(), tck);

SELECT count() FROM tck_dist SETTINGS parallel_replicas_custom_key = 'tck_dist.x'; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }
SELECT count() FROM tck_dist SETTINGS parallel_replicas_custom_key = 'a'; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }
-- The replicas return partial counts, so aggregate them on top.
SELECT sum(c) FROM (SELECT count() AS c FROM tck_dist) SETTINGS parallel_replicas_custom_key = 'v';

SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT count() FROM tck SETTINGS parallel_replicas_custom_key = 'tck.x'; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }
SELECT count() FROM tck SETTINGS parallel_replicas_custom_key = 'a'; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }
SELECT sum(c) FROM (SELECT count() AS c FROM tck) SETTINGS parallel_replicas_custom_key = 'v';

DROP TABLE tck_dist;
DROP TABLE tck;
