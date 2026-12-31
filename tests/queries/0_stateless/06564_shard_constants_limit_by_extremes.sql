-- Tags: shard

-- An expression that is constant on every shard can differ between the shards, so they have to send it for `LIMIT BY` and `extremes` too.

DROP TABLE IF EXISTS dist_1;
DROP TABLE IF EXISTS dist_2;
DROP TABLE IF EXISTS alias_dist;
DROP TABLE IF EXISTS alias_local;
DROP VIEW IF EXISTS shard_view;

-- The first shard returns the ids 0 and 2, the second one 1 and 3.
CREATE VIEW shard_view AS SELECT number AS id, 'env' || toString(shardNum()) AS env FROM numbers(4) WHERE number % 2 = shardNum() - 1;
CREATE TABLE dist_1 AS shard_view ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), shard_view);
CREATE TABLE dist_2 AS shard_view ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), shard_view);

SELECT '-- LIMIT BY';
SELECT id, shardNum(), _shard_num * 10 FROM dist_1 ORDER BY id LIMIT 1 BY id;
SELECT id, upper(env) FROM dist_1 ORDER BY id LIMIT 1 BY id;

SELECT '-- extremes';
SELECT id, shardNum(), _shard_num * 10 FROM dist_1 ORDER BY id SETTINGS extremes = 1;
SELECT id, upper(env) FROM dist_1 ORDER BY id SETTINGS extremes = 1;

SELECT '-- Merge over two Distributed tables';
SELECT id, shardNum(), upper(env) FROM merge(currentDatabase(), '^dist_[12]$') ORDER BY id;

SELECT '-- ALIAS column';
CREATE TABLE alias_local (id UInt64, s UInt32 ALIAS shardNum()) ENGINE = MergeTree ORDER BY id;
INSERT INTO alias_local VALUES (1);
CREATE TABLE alias_dist AS alias_local ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), alias_local);
SELECT * FROM (SELECT id, s FROM alias_dist LIMIT 2 BY id) ORDER BY ALL;

SELECT '-- parallel replicas';
SELECT id, upper(env) FROM (SELECT id, 'q' AS env FROM alias_local) ORDER BY id
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 2, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 0;

SELECT '-- expressions the initiator can make itself';
SELECT id, if(1, 'a', toString(tcpPort())) FROM dist_1 ORDER BY id LIMIT 1 BY id;
SELECT id, repeat(toString(tcpPort()), 300) FROM alias_local ORDER BY id FORMAT Null
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 2, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 0;

SELECT '-- shards that read with parallel replicas';
SELECT id, tcpPort() = 0 FROM cluster(test_cluster_two_shard_three_replicas_localhost, currentDatabase(), alias_local) ORDER BY id LIMIT 1 BY id
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 0,
    serialize_query_plan = 0;

DROP TABLE alias_dist;
DROP TABLE alias_local;
DROP TABLE dist_2;
DROP TABLE dist_1;
DROP VIEW shard_view;
