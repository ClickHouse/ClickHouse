-- Tags: distributed

-- The shards run the joins below from the serialized query plan, so the `join_algorithm` list is written into the plan.
-- Its values are spelled there by a separate enum (`QueryPlanJoinAlgorithm`), which has to know `sorted_merge` and
-- `parallel_sorted_merge` too: without them the plan could not be written, and the query failed with `UNKNOWN_JOIN`.

DROP TABLE IF EXISTS smsp_left;
DROP TABLE IF EXISTS smsp_right;

CREATE TABLE smsp_left (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE smsp_right (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO smsp_left SELECT number, number FROM numbers(1000);
INSERT INTO smsp_right SELECT number * 2, number FROM numbers(1000);

SELECT 'hash', count(), sum(l.v), sum(r.v)
FROM cluster('test_cluster_two_shards', currentDatabase(), smsp_left) AS l
INNER JOIN cluster('test_cluster_two_shards', currentDatabase(), smsp_right) AS r ON l.id = r.id
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0, join_algorithm = 'hash';

SELECT 'sorted_merge', count(), sum(l.v), sum(r.v)
FROM cluster('test_cluster_two_shards', currentDatabase(), smsp_left) AS l
INNER JOIN cluster('test_cluster_two_shards', currentDatabase(), smsp_right) AS r ON l.id = r.id
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0, join_algorithm = 'sorted_merge,hash';

SELECT 'parallel_sorted_merge', count(), sum(l.v), sum(r.v)
FROM cluster('test_cluster_two_shards', currentDatabase(), smsp_left) AS l
INNER JOIN cluster('test_cluster_two_shards', currentDatabase(), smsp_right) AS r ON l.id = r.id
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0, join_algorithm = 'parallel_sorted_merge,hash';

DROP TABLE smsp_left;
DROP TABLE smsp_right;
