-- Tags: shard

-- A mutation shares the set of the same subquery between scopes with different `transform_null_in`.
-- Such a set is not sent to the shards for a pushed down `IN`.

CREATE TABLE events_local (id UInt32, n Nullable(UInt32)) ENGINE = MergeTree ORDER BY id AS SELECT number, number FROM numbers(100);
CREATE TABLE events AS events_local ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), events_local);
CREATE TABLE lookup (n Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple() AS SELECT nullIf(number, 3) FROM numbers(10);
CREATE TABLE target (id UInt32, n Nullable(UInt32)) ENGINE = MergeTree ORDER BY n SETTINGS allow_nullable_key = 1 AS SELECT number, number FROM numbers(20);

ALTER TABLE target DELETE WHERE n IN (SELECT n FROM lookup) AND id IN (
    SELECT id FROM (SELECT id, n FROM events) WHERE n IN (SELECT n FROM lookup)
    SETTINGS transform_null_in = 1, distributed_product_mode = 'global', prefer_localhost_replica = 0, serialize_query_plan = 0, enable_parallel_replicas = 0)
SETTINGS mutations_sync = 1, allow_nondeterministic_mutations = 1;

SELECT count() FROM target;

-- The table for the set is made for the first branch, and then the read of `target` takes another set from the cache.
INSERT INTO target SELECT number, number FROM numbers(10);
ALTER TABLE target DELETE WHERE n IN (SELECT n FROM lookup) AND id IN (
    SELECT id FROM (
        (SELECT id, n FROM events SETTINGS transform_null_in = 1) UNION ALL (SELECT id, n FROM events SETTINGS transform_null_in = 0) UNION ALL SELECT id, n FROM target)
    WHERE n IN (SELECT n FROM lookup)
    SETTINGS transform_null_in = 1, distributed_product_mode = 'global', prefer_localhost_replica = 0, serialize_query_plan = 0, enable_parallel_replicas = 0)
SETTINGS mutations_sync = 1, allow_nondeterministic_mutations = 1;

SELECT count() FROM target;

DROP TABLE target;
DROP TABLE lookup;
DROP TABLE events;
DROP TABLE events_local;
