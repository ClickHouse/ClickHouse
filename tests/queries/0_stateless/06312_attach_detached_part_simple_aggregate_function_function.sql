-- Tags: zookeeper, no-shared-merge-tree
-- Tag no-shared-merge-tree: FETCH PARTITION is not supported by SharedMergeTree
-- https://github.com/ClickHouse/ClickHouse/pull/142860

SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS src_sum;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS dst_sum;

CREATE TABLE src_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{database}/{shard}/tables/src_sum', '{replica}') ORDER BY k;
CREATE TABLE dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{database}/{shard}/tables/dst_max', '{replica}') ORDER BY k;
CREATE TABLE dst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{database}/{shard}/tables/dst_sum', '{replica}') ORDER BY k;

SYSTEM STOP MERGES src_sum;
INSERT INTO src_sum VALUES (1, 10);
INSERT INTO src_sum VALUES (1, 20);

-- The parts of a table with another function are refused and stay in detached.
ALTER TABLE dst_max FETCH PARTITION tuple() FROM '/clickhouse/{database}/{shard}/tables/src_sum';
ALTER TABLE dst_max ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM dst_max;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'dst_max' AND startsWith(name, 'all_');

-- The same function is attached.
ALTER TABLE dst_sum FETCH PARTITION tuple() FROM '/clickhouse/{database}/{shard}/tables/src_sum';
ALTER TABLE dst_sum ATTACH PARTITION tuple();
SELECT k, s FROM dst_sum ORDER BY s;

DROP TABLE src_sum;
DROP TABLE dst_max;
DROP TABLE dst_sum;
