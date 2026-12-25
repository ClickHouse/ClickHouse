-- Tags: distributed

-- Test for https://github.com/ClickHouse/ClickHouse/issues/114174
-- optimize_functions_to_subcolumns never applied through a Distributed table; now shards apply
-- it inside WHERE/PREWHERE, where it cannot change the header expected by the initiator.

SET optimize_functions_to_subcolumns = 1;
SET optimize_functions_to_subcolumns_on_shards = 1;
SET enable_parallel_replicas = 0;
SET log_queries = 1;

DROP VIEW IF EXISTS v_map_shard_plan_remote;
DROP TABLE IF EXISTS t_map_shard_merge;
DROP TABLE IF EXISTS t_map_shard;
DROP TABLE IF EXISTS t_map_shard_dist;

CREATE TABLE t_map_shard (id UInt64, tags Map(String, String), arr Array(String), n Nullable(UInt64), j JSON)
ENGINE = MergeTree ORDER BY id
SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_buckets_strategy = 'constant', max_buckets_in_map = 20, map_buckets_min_avg_size = 0,
    index_granularity = 8192, min_bytes_for_wide_part = 0;

INSERT INTO t_map_shard SELECT
    number,
    mapFromArrays(arrayMap(i -> 'k' || toString(i), range(20)), arrayMap(i -> concat(repeat('v', 200), toString(number % 7)), range(20))),
    arrayMap(i -> repeat('a', 100), range(10)),
    if(number % 3 = 0, NULL, number),
    CAST(concat('{"a":[{"b":"', repeat('w', 200), toString(number % 5), '","pad":"', repeat('x', 2000), '"}]}') AS JSON)
FROM numbers(1000);

CREATE TABLE t_map_shard_dist AS t_map_shard ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_map_shard);
CREATE TABLE t_map_shard_merge AS t_map_shard ENGINE = Merge(currentDatabase(), '^t_map_shard(_dist)?$');

CREATE VIEW v_map_shard_plan_remote AS
SELECT count() AS c FROM t_map_shard_dist
WHERE tags['k1'] != ''
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0;

SELECT 'correctness';

SELECT count() FROM t_map_shard WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_local';
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_local', prefer_localhost_replica = 1, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_remote', prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_plan', prefer_localhost_replica = 1, serialize_query_plan = 1;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_plan_remote', prefer_localhost_replica = 0, serialize_query_plan = 1;
-- Nested distributed query: outer remote() sends SECONDARY_QUERY to intermediate, whose view builds a
-- serialized logical plan (build_logical_plan = true) for the leaf shard; must not rewrite on intermediate.
SELECT sum(c) FROM remote('127.0.0.1', currentDatabase(), v_map_shard_plan_remote) SETTINGS log_comment = '04838_map_dist_nested_plan_remote', prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_noopt', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns = 0;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_shard_off', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns_on_shards = 0, query_plan_remove_unused_subcolumns = 0;
SELECT count() FROM t_map_shard_dist WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_dist_remote_shard_off', prefer_localhost_replica = 0, serialize_query_plan = 0, optimize_functions_to_subcolumns_on_shards = 0, query_plan_remove_unused_subcolumns = 0;

-- Merge over MergeTree + Distributed: outer StorageMerge declines subcolumn optimization because
-- of the Distributed child, so child plans run the shard filter-only pass instead.
SELECT count() FROM t_map_shard_merge WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_merge', prefer_localhost_replica = 1, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_merge WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_merge_noopt', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns = 0;
SELECT count() FROM t_map_shard_merge WHERE tags['k1'] != '' SETTINGS log_comment = '04838_map_merge_shard_off', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns_on_shards = 0, query_plan_remove_unused_subcolumns = 0;

SELECT count() FROM t_map_shard_dist WHERE mapContainsKey(tags, 'k1');
SELECT count() FROM t_map_shard_dist WHERE mapContainsKey(tags, 'no_such_key');
SELECT count() FROM t_map_shard_dist WHERE n IS NULL;
SELECT count() FROM t_map_shard_dist WHERE notEmpty(arr) SETTINGS log_comment = '04838_arr_dist', prefer_localhost_replica = 1, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_dist WHERE notEmpty(arr) SETTINGS log_comment = '04838_arr_dist_noopt', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns = 0;

-- Chained rewrite: j.a[1].b -> arrayElement(j.a.:`Array(JSON)`.b, 1) on the shard.
SELECT count() FROM t_map_shard WHERE j.a[1].b = concat(repeat('w', 200), '3') SETTINGS log_comment = '04838_json_local';
SELECT count() FROM t_map_shard_dist WHERE j.a[1].b = concat(repeat('w', 200), '3') SETTINGS log_comment = '04838_json_dist', prefer_localhost_replica = 1, serialize_query_plan = 0;
SELECT count() FROM t_map_shard_dist WHERE j.a[1].b = concat(repeat('w', 200), '3') SETTINGS log_comment = '04838_json_dist_noopt', prefer_localhost_replica = 1, serialize_query_plan = 0, optimize_functions_to_subcolumns = 0;

SELECT 'header stability';

-- Only the WHERE occurrence may be rewritten on the shard; the intermediate header must not change.
SELECT substring(tags['k1'], 1, 5) FROM t_map_shard_dist WHERE tags['k1'] != '' ORDER BY id LIMIT 1;
SELECT substring(tags['k1'], 201) AS v, count() FROM t_map_shard_dist WHERE tags['k1'] != '' GROUP BY v ORDER BY v SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT substring(tags['k1'], 201) AS v, count() FROM t_map_shard_dist WHERE tags['k1'] != '' GROUP BY v ORDER BY v SETTINGS prefer_localhost_replica = 1, serialize_query_plan = 1;
SELECT substring(tags['k1'], 201) AS v, count() FROM t_map_shard_dist WHERE tags['k1'] != '' GROUP BY v ORDER BY v SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;
SELECT id FROM t_map_shard_dist WHERE tags['k1'] != '' ORDER BY id LIMIT 2 SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT id, substring(tags['k1'], 201), row_number() OVER (ORDER BY id) AS rn FROM t_map_shard_dist WHERE tags['k1'] != '' ORDER BY id, rn LIMIT 2 SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_remove_unused_subcolumns = 0;
SELECT substring(tags['k1'], 201) AS v, count() FROM t_map_shard_merge WHERE tags['k1'] != '' GROUP BY v ORDER BY v SETTINGS prefer_localhost_replica = 1, serialize_query_plan = 0;

SELECT 'shared alias and non-deterministic filter';

-- Shared alias rewritten in place (mapContainsKey, chained j.a[1].b) must not mutate other clauses.
SELECT mapContainsKey(tags, 'k1') AS x, count() FROM t_map_shard_dist WHERE x GROUP BY x
    SETTINGS enable_identifier_resolve_cache = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT substring(toString(x), 201), cnt FROM (
    SELECT j.a[1].b AS x, count() AS cnt FROM t_map_shard_dist
    WHERE x = concat(repeat('w', 200), '3')
    GROUP BY x
) ORDER BY ALL
    SETTINGS allow_suspicious_types_in_group_by = 1, enable_identifier_resolve_cache = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT substring(toString(x), 201), cnt FROM (
    SELECT j.a[1].b AS x, count() AS cnt FROM t_map_shard_dist
    WHERE x = concat(repeat('w', 200), '3')
    GROUP BY x
) ORDER BY ALL
    SETTINGS allow_suspicious_types_in_group_by = 1, enable_identifier_resolve_cache = 1, prefer_localhost_replica = 1, serialize_query_plan = 0;

-- Uses under arrayJoin or rand must not be rewritten in WHERE alone.
SELECT arrayJoin(mapKeys(tags)) AS k, count() FROM t_map_shard_dist WHERE id < 10 AND k = 'k1' GROUP BY k ORDER BY k
    SETTINGS enable_identifier_resolve_cache = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT countIf(r != 0), count() > 0 FROM t_map_shard_dist WHERE (rand(toString(j.a[1].b)) % 2 AS r) = 0
    SETTINGS enable_identifier_resolve_cache = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;

-- Parallel-replica secondary queries skip the shard pass (the initiator already ran the full pass).
SELECT count() FROM t_map_shard WHERE tags['k1'] != ''
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
        cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
        parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0,
        parallel_replicas_plan_based = 0, serialize_query_plan = 0, automatic_parallel_replicas_mode = 0;

SELECT 'read amplification';

SYSTEM FLUSH LOGS query_log;

-- Distributed queries must read several times less data than with the optimization disabled
-- (including serialized plans on remote shards via `removeUnusedSubcolumns`), except when both
-- `optimize_functions_to_subcolumns_on_shards = 0` and `query_plan_remove_unused_subcolumns = 0`.
WITH
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_map_dist_noopt') AS whole_map_bytes,
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_map_local') AS local_bytes
SELECT
    log_comment,
    max(read_bytes) * 3 < whole_map_bytes AS reads_subcolumn,
    max(read_bytes) < 3 * local_bytes AS parity_with_local
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN (
        '04838_map_dist_local', '04838_map_dist_nested_plan_remote', '04838_map_dist_remote',
        '04838_map_dist_plan', '04838_map_dist_plan_remote', '04838_map_dist_shard_off',
        '04838_map_dist_remote_shard_off'
    )
GROUP BY log_comment
ORDER BY log_comment;

WITH
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_map_merge_noopt') AS whole_merge_bytes
SELECT
    log_comment,
    max(read_bytes) * 3 < whole_merge_bytes AS reads_subcolumn
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('04838_map_merge', '04838_map_merge_shard_off')
GROUP BY log_comment
ORDER BY log_comment;

WITH
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_arr_dist_noopt') AS whole_array_bytes
SELECT
    log_comment,
    max(read_bytes) * 3 < whole_array_bytes AS reads_subcolumn
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = '04838_arr_dist'
GROUP BY log_comment;

WITH
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_json_dist_noopt') AS whole_json_bytes,
    (SELECT max(read_bytes) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '04838_json_local') AS local_bytes
SELECT
    log_comment,
    max(read_bytes) * 3 < whole_json_bytes AS reads_subcolumn,
    max(read_bytes) < 3 * local_bytes AS parity_with_local
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = '04838_json_dist'
GROUP BY log_comment;

DROP VIEW v_map_shard_plan_remote;
DROP TABLE t_map_shard_merge;
DROP TABLE t_map_shard_dist;
DROP TABLE t_map_shard;
