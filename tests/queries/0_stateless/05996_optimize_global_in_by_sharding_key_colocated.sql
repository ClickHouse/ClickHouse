-- Tags: distributed, no-parallel
-- Uses shared `shard_0` / `shard_1` databases via `test_cluster_two_shards_different_databases`
-- to verify genuine co-located sharding (distinct data per shard, inserted via Distributed tables)
-- produces identical results for `GLOBAL IN` and `GLOBAL NOT IN` with
-- `optimize_global_in_by_sharding_key = 0` and `1`, while eliminating temporary table broadcast.

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET prefer_global_in_and_join = 0;
SET distributed_product_mode = 'deny';
SET serialize_query_plan = 0;

CREATE DATABASE IF NOT EXISTS shard_0;
CREATE DATABASE IF NOT EXISTS shard_1;

DROP TABLE IF EXISTS l_dist_05996;
DROP TABLE IF EXISTS r_dist_05996;
DROP TABLE IF EXISTS l_dist_hash_05996;
DROP TABLE IF EXISTS r_dist_hash_05996;
DROP TABLE IF EXISTS shard_0.l_local_05996;
DROP TABLE IF EXISTS shard_1.l_local_05996;
DROP TABLE IF EXISTS shard_0.r_local_05996;
DROP TABLE IF EXISTS shard_1.r_local_05996;
DROP TABLE IF EXISTS shard_0.l_local_hash_05996;
DROP TABLE IF EXISTS shard_1.l_local_hash_05996;
DROP TABLE IF EXISTS shard_0.r_local_hash_05996;
DROP TABLE IF EXISTS shard_1.r_local_hash_05996;

CREATE TABLE shard_0.l_local_05996 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_05996 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_05996 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.r_local_05996 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;

CREATE TABLE l_dist_05996 (k UInt64, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_05996', k);
CREATE TABLE r_dist_05996 (rk UInt64, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_05996', rk);

-- Insert through Distributed tables so rows are truly co-located by sharding key.
INSERT INTO l_dist_05996 SELECT number % 100, number FROM numbers(300);
INSERT INTO r_dist_05996 SELECT number % 80, number * 10 FROM numbers(160);

-- Confirm data is actually split across both shards.
SELECT 'shards_populated',
    (SELECT count() > 0 FROM shard_0.l_local_05996),
    (SELECT count() > 0 FROM shard_1.l_local_05996),
    (SELECT count() > 0 FROM shard_0.r_local_05996),
    (SELECT count() > 0 FROM shard_1.r_local_05996);

SELECT 'direct_sharding_global_in_exact_equivalence';
SELECT count(), sum(lv), sum(k * 1000 + lv)
FROM l_dist_05996
WHERE k GLOBAL IN (SELECT rk FROM r_dist_05996)
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT count(), sum(lv), sum(k * 1000 + lv)
FROM l_dist_05996
WHERE k GLOBAL IN (SELECT rk FROM r_dist_05996)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'direct_sharding_global_not_in_exact_equivalence';
SELECT count(), sum(lv), sum(k * 1000 + lv)
FROM l_dist_05996
WHERE k GLOBAL NOT IN (SELECT rk FROM r_dist_05996)
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT count(), sum(lv), sum(k * 1000 + lv)
FROM l_dist_05996
WHERE k GLOBAL NOT IN (SELECT rk FROM r_dist_05996)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Hash sharding key (`cityHash64`) with String keys across real shards.
CREATE TABLE shard_0.l_local_hash_05996 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_1.l_local_hash_05996 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_0.r_local_hash_05996 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
CREATE TABLE shard_1.r_local_hash_05996 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;

CREATE TABLE l_dist_hash_05996 (s String, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_hash_05996', cityHash64(s));
CREATE TABLE r_dist_hash_05996 (rs String, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_hash_05996', cityHash64(rs));

INSERT INTO l_dist_hash_05996 SELECT concat('u_', toString(number % 100)), number FROM numbers(200);
INSERT INTO r_dist_hash_05996 SELECT concat('u_', toString(number % 50)), number * 3 FROM numbers(150);

SELECT 'hash_sharding_global_in_exact_equivalence';
SELECT count(), sum(lv)
FROM l_dist_hash_05996
WHERE s GLOBAL IN (SELECT rs FROM r_dist_hash_05996)
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT count(), sum(lv)
FROM l_dist_hash_05996
WHERE s GLOBAL IN (SELECT rs FROM r_dist_hash_05996)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'hash_sharding_global_not_in_exact_equivalence';
SELECT count(), sum(lv)
FROM l_dist_hash_05996
WHERE s GLOBAL NOT IN (SELECT rs FROM r_dist_hash_05996)
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT count(), sum(lv)
FROM l_dist_hash_05996
WHERE s GLOBAL NOT IN (SELECT rs FROM r_dist_hash_05996)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Cleanup
DROP TABLE l_dist_05996;
DROP TABLE r_dist_05996;
DROP TABLE l_dist_hash_05996;
DROP TABLE r_dist_hash_05996;
DROP TABLE shard_0.l_local_05996;
DROP TABLE shard_1.l_local_05996;
DROP TABLE shard_0.r_local_05996;
DROP TABLE shard_1.r_local_05996;
DROP TABLE shard_0.l_local_hash_05996;
DROP TABLE shard_1.l_local_hash_05996;
DROP TABLE shard_0.r_local_hash_05996;
DROP TABLE shard_1.r_local_hash_05996;
