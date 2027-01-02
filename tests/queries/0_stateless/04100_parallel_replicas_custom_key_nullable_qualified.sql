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

-- `Dynamic` can contain `NULL` without being `Nullable`.
DROP TABLE IF EXISTS tck_dynamic;
DROP TABLE IF EXISTS tck_dynamic_dist;
CREATE TABLE tck_dynamic (x Dynamic, v UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tck_dynamic VALUES (1, 10), (NULL, 20);
CREATE TABLE tck_dynamic_dist AS tck_dynamic ENGINE = Distributed(test_cluster_one_shard_three_replicas_localhost, currentDatabase(), tck_dynamic);
SELECT count() FROM tck_dynamic_dist SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }

-- The table of the initiator may declare the key as not nullable while it is nullable on the shard.
-- The initiator cannot see it, so the filter sent to the shard throws on a `NULL` key.
DROP TABLE IF EXISTS tck_shard;
DROP TABLE IF EXISTS tck_remote;
CREATE TABLE tck_shard (x UInt32, v UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE tck_remote AS tck_shard ENGINE = Remote('127.0.0.{1|2}', currentDatabase(), tck_shard);
ALTER TABLE tck_shard MODIFY COLUMN x Nullable(UInt32);
INSERT INTO tck_shard VALUES (1, 10), (2, 20), (4, 40);
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0;
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0,
    parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key_range_upper = 10;
-- The `NULL` key is in the same part as the other keys: in range mode, the index may skip a part where every key
-- is `NULL` before the filter is evaluated.
TRUNCATE TABLE tck_shard;
INSERT INTO tck_shard VALUES (1, 10), (2, 20), (NULL, 30), (4, 40);
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0,
    parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key_range_upper = 10; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }


-- `Dynamic` and `Variant` can contain `NULL` without being `Nullable`, and converting them to the non-nullable key type
-- directly would turn `NULL` into the default value, so the filter sent to the shard still throws on a `NULL` key.
DROP TABLE IF EXISTS tck_shard_dynamic;
DROP TABLE IF EXISTS tck_shard_variant;
DROP TABLE IF EXISTS tck_remote_dynamic;
DROP TABLE IF EXISTS tck_remote_variant;
CREATE TABLE tck_shard_dynamic (x Dynamic, v UInt32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tck_shard_variant (x Variant(UInt32, String), v UInt32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tck_remote_dynamic (x UInt32, v UInt32) ENGINE = Remote('127.0.0.{1|2}', currentDatabase(), tck_shard_dynamic);
CREATE TABLE tck_remote_variant (x UInt32, v UInt32) ENGINE = Remote('127.0.0.{1|2}', currentDatabase(), tck_shard_variant);
INSERT INTO tck_shard_dynamic VALUES (1, 10), (2, 20), (4, 40);
INSERT INTO tck_shard_variant VALUES (1, 10), (2, 20), (4, 40);
-- Without a `NULL` key, both modes read every row once.
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_dynamic) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0;
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_variant) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0,
    parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key_range_upper = 10;
INSERT INTO tck_shard_dynamic VALUES (NULL, 30);
INSERT INTO tck_shard_variant VALUES (NULL, 30);
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_dynamic) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_dynamic) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0,
    parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key_range_upper = 10; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_variant) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT sum(c) FROM (SELECT count() AS c FROM tck_remote_variant) SETTINGS parallel_replicas_custom_key = 'x', parallel_replicas_for_non_replicated_merge_tree = 0,
    parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key_range_upper = 10; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
DROP TABLE tck_remote_variant;
DROP TABLE tck_remote_dynamic;
DROP TABLE tck_shard_variant;
DROP TABLE tck_shard_dynamic;

DROP TABLE tck_remote;
DROP TABLE tck_shard;
DROP TABLE tck_dynamic_dist;
DROP TABLE tck_dynamic;
DROP TABLE tck_dist;
DROP TABLE tck;
