-- All NULLs are one key of `GROUP BY`, `DISTINCT`, `LIMIT BY` and a window, but `assumeNotNull` in a partition or sharding
-- key reads the value stored under each NULL, so one key can be in several partitions or shards.

SET max_threads = 2, optimize_use_implicit_projections = 0, optimize_aggregation_in_order = 0;
SET allow_aggregate_partitions_independently = 1, force_aggregate_partitions_independently = 1;
SET allow_distinct_partitions_independently = 1, force_distinct_partitions_independently = 1;
SET allow_window_partitions_independently = 1, force_window_partitions_independently = 1;
SET allow_limit_by_partitions_independently = 1;
-- The limits of the test profile switch the independent aggregation and the independent window sort off.
SET max_rows_to_group_by = 0, max_rows_to_sort = 0, max_bytes_to_sort = 0;

DROP TABLE IF EXISTS dense;
CREATE TABLE dense (k Nullable(UInt64), n UInt64) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, nullable_serialization_version = 'basic';
INSERT INTO dense SELECT nullIf(number % 2, number % 2), number FROM numbers(1000);

SELECT 'partitions', uniqExact(_partition_id) FROM dense;
SELECT 'GROUP BY', k, count() FROM dense GROUP BY k;
SELECT 'DISTINCT', count() FROM (SELECT DISTINCT k FROM dense);
SELECT 'LIMIT BY', count() FROM (SELECT k FROM dense LIMIT 1 BY k);
SELECT 'window', max(c) FROM (SELECT count() OVER (PARTITION BY k) AS c FROM dense);

-- A sparse column does not store the values under NULL, so the same expression in the query can give another value.
DROP TABLE IF EXISTS sparse;
CREATE TABLE sparse (k Nullable(UInt64), n UInt64) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse SELECT nullIf(number % 2, number % 2), number FROM numbers(1000);
SELECT 'no group twice', count() = uniqExact(a) FROM (SELECT assumeNotNull(k) AS a FROM sparse GROUP BY a)
SETTINGS optimize_uniq_to_count = 0;

-- `ifNull` gives all NULLs one value, so the partitions are still aggregated independently.
DROP TABLE IF EXISTS if_null;
CREATE TABLE if_null (k Nullable(UInt64), n UInt64) ENGINE = MergeTree PARTITION BY ifNull(k, 0) ORDER BY n
SETTINGS allow_nullable_key = 1;
INSERT INTO if_null SELECT nullIf(number % 2, 0), number FROM numbers(1000);
SELECT 'ifNull', count() FROM (EXPLAIN actions = 1 SELECT k, count() FROM if_null GROUP BY k)
WHERE explain LIKE '%Skip merging: 1%'
SETTINGS explain_query_plan_default = 'legacy', enable_parallel_replicas = 0;

SELECT 'sharding key', count() FROM (
    SELECT k
    FROM remote('127.0.0.{1,2}', view(SELECT nullIf(toUInt64(shardNum() - 1), shardNum() - 1) AS k), assumeNotNull(k))
    GROUP BY k)
SETTINGS prefer_localhost_replica = 0, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1;

DROP TABLE dense, sparse, if_null;
