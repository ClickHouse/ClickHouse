-- Tags: distributed, no-parallel
-- no-parallel: clears the query cache.
SYSTEM CLEAR QUERY CACHE;
-- The initiator materializes the GLOBAL IN subquery before sending the query to the shards.
SET enable_analyzer = 1, parallel_replicas_plan_based = 0, use_query_cache = 0;
SET query_cache_min_query_runs = 0, query_cache_min_query_duration = 0, query_cache_ttl = 300;
SET query_cache_tag = '06493_global_in_subquery_cache';

CREATE TABLE local_src (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE dist_src AS local_src ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), local_src);
INSERT INTO local_src VALUES (1), (2);

SELECT DISTINCT a FROM dist_src WHERE a GLOBAL IN (SELECT number FROM numbers(2) SETTINGS use_query_cache = 1);
SELECT count() FROM system.query_cache
WHERE tag = '06493_global_in_subquery_cache' AND is_subquery;

DROP TABLE dist_src;
DROP TABLE local_src;
SYSTEM CLEAR QUERY CACHE;
