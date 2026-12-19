-- A read with parallel replicas with a custom key is sent to the replicas as query text. A replica must not return
-- the rows excluded by `additional_table_filters` when it would match the filter differently: by the short table
-- name against its own current database, or by an alias the shipped query renames.

DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number, number % 12 FROM numbers(60);

SET max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, enable_parallel_replicas = 1;

SELECT 'short name, sampling';
SELECT DISTINCT v FROM t ORDER BY v
SETTINGS additional_table_filters = {'t': 'v < 9'}, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'v';

SELECT 'short name, range';
SELECT DISTINCT v FROM t ORDER BY v
SETTINGS additional_table_filters = {'t': 'v < 9'}, parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'k';

SELECT 'alias';
SELECT DISTINCT v FROM t AS a ORDER BY v
SETTINGS additional_table_filters = {'a': 'v < 9'}, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'v';

SELECT 'subquery';
SELECT DISTINCT v FROM (SELECT v FROM t) ORDER BY v
SETTINGS additional_table_filters = {'t': 'v < 9'}, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'v';

-- Parallel replicas are required, but the custom-key read cannot keep the filters.
SELECT DISTINCT v FROM t ORDER BY v
SETTINGS additional_table_filters = {'t': 'v < 9'}, enable_parallel_replicas = 2,
    parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'v'; -- { serverError SUPPORT_IS_DISABLED }

DROP TABLE t;
