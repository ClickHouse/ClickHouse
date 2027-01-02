-- Tags: distributed
-- The initiator needs the map lookup computed for the filter in the intermediate window header.
DROP TABLE IF EXISTS t_window_map;
CREATE TABLE t_window_map (id UInt64, m Map(String, LowCardinality(Nullable(String))))
ENGINE = MergeTree ORDER BY id
SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_window_map VALUES (1, {'k': 'yes'}), (2, {'k': 'no'});

SELECT id, m['k'], row_number() OVER (ORDER BY id) AS rn
FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_window_map)
WHERE m['k'] = 'yes'
ORDER BY id, rn
LIMIT 4
SETTINGS optimize_functions_to_subcolumns = 1, optimize_functions_to_subcolumns_on_shards = 1,
    optimize_move_to_prewhere = 0, optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0,
    enable_parallel_replicas = 0, parallel_replicas_plan_based = 0, serialize_query_plan = 0,
    make_distributed_plan = 0, prefer_localhost_replica = 0;

DROP TABLE t_window_map;
