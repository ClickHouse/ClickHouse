-- Tags: no-parallel
-- Tag no-parallel: the top-K read skips granules by the entries of an earlier read in the server-wide query condition cache, which other tests clear

-- When `count` by primary key columns is declined, a `GROUP BY k ORDER BY k LIMIT n` read keeps the
-- granule skipping of the GROUP BY top-K, locally and on the shards of a distributed query.

SET use_primary_key_for_group_by_count = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SET optimize_aggregation_in_order = 0, enable_parallel_replicas = 0, serialize_query_plan = 0, make_distributed_plan = 0, prefer_localhost_replica = 1;
SET enable_group_by_top_k_optimization = 1, enable_group_by_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SET force_primary_key_reverse_order = 0, use_indexes_refiner_in_read_pools = 0;
SET use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1;

DROP TABLE IF EXISTS t_pk_count_top_k;

-- Unique keys, so no run of granules is counted.
CREATE TABLE t_pk_count_top_k (k UInt64, v UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO t_pk_count_top_k SELECT number, number % 1000 FROM numbers(2000000);
OPTIMIZE TABLE t_pk_count_top_k FINAL;

-- The first reads of each query fill the query condition cache, which then holds the granules beyond the top 10.
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM t_pk_count_top_k GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM t_pk_count_top_k GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM t_pk_count_top_k GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count_top_k) GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count_top_k) GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count_top_k) GROUP BY k ORDER BY k LIMIT 10) FORMAT Null SETTINGS use_primary_key_for_group_by_count = 0;

SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM t_pk_count_top_k GROUP BY k ORDER BY k LIMIT 10)
SETTINGS use_primary_key_for_group_by_count = 0, log_comment = 'pk_count_top_k_local_off';
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM t_pk_count_top_k GROUP BY k ORDER BY k LIMIT 10)
SETTINGS use_primary_key_for_group_by_count = 1, log_comment = 'pk_count_top_k_local_on';
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count_top_k) GROUP BY k ORDER BY k LIMIT 10)
SETTINGS use_primary_key_for_group_by_count = 0, log_comment = 'pk_count_top_k_remote_off';
SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count_top_k) GROUP BY k ORDER BY k LIMIT 10)
SETTINGS use_primary_key_for_group_by_count = 1, log_comment = 'pk_count_top_k_remote_on';

SYSTEM FLUSH LOGS query_log;

-- With the setting on, the read selects no more granules than with it off, which ran just before.
SELECT
    sumIf(ProfileEvents['SelectedMarks'], log_comment = 'pk_count_top_k_local_on') <= sumIf(ProfileEvents['SelectedMarks'], log_comment = 'pk_count_top_k_local_off'),
    sumIf(ProfileEvents['SelectedMarks'], log_comment = 'pk_count_top_k_remote_on') <= sumIf(ProfileEvents['SelectedMarks'], log_comment = 'pk_count_top_k_remote_off')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE 'pk_count_top_k_%' AND event_date >= yesterday();

DROP TABLE t_pk_count_top_k;
