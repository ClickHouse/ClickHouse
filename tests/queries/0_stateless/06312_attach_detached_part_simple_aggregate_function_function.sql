-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: FETCH PARTITION is not supported by SharedMergeTree
-- Tag no-replicated-database: FETCH PARTITION can select the second replica before it has all the parts
-- https://github.com/ClickHouse/ClickHouse/pull/142860

SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS src_sum;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS dst_sum;
DROP TABLE IF EXISTS own_replicated;
DROP TABLE IF EXISTS own_plain;
DROP TABLE IF EXISTS src_skipped;
DROP TABLE IF EXISTS via_src;
DROP TABLE IF EXISTS via_plain;
DROP TABLE IF EXISTS via_dst;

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

-- After `RENAME COLUMN s TO r`, the column `r` of the table reads the column `s` of the parts, so they are still refused.
-- The row gives the partition the mutation of the rename.
INSERT INTO dst_max VALUES (2, 1);
ALTER TABLE dst_max RENAME COLUMN s TO r;
ALTER TABLE dst_max ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
SELECT k, r FROM dst_max ORDER BY k;

-- The same function is attached.
ALTER TABLE dst_sum FETCH PARTITION tuple() FROM '/clickhouse/{database}/{shard}/tables/src_sum';
ALTER TABLE dst_sum ATTACH PARTITION tuple();
SELECT k, s FROM dst_sum ORDER BY s;

-- After `DROP COLUMN z` and `RENAME COLUMN a TO z`, the column `z` of a `ReplicatedMergeTree` table reads the column `a`
-- of its detached part, so the part attaches. A `MergeTree` table reads the column `z` of the part, so it refuses the part.
CREATE TABLE own_replicated (k UInt8, a SimpleAggregateFunction(sum, UInt64), z SimpleAggregateFunction(max, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{database}/{shard}/tables/own_replicated', '{replica}') ORDER BY k;
CREATE TABLE own_plain (k UInt8, a SimpleAggregateFunction(sum, UInt64), z SimpleAggregateFunction(max, UInt64))
ENGINE = AggregatingMergeTree ORDER BY k;

INSERT INTO own_replicated VALUES (1, 10, 100);
INSERT INTO own_plain VALUES (1, 10, 100);
ALTER TABLE own_replicated DETACH PARTITION tuple();
ALTER TABLE own_plain DETACH PARTITION tuple();
ALTER TABLE own_replicated DROP COLUMN z;
ALTER TABLE own_plain DROP COLUMN z;
ALTER TABLE own_replicated RENAME COLUMN a TO z;
ALTER TABLE own_plain RENAME COLUMN a TO z;
ALTER TABLE own_replicated ATTACH PARTITION tuple();
ALTER TABLE own_plain ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
SELECT k, z FROM own_replicated;

-- A column skipped on insert is read as the default of the type its marker records, so the marker is checked as well.
CREATE TABLE src_skipped (k UInt8, s SimpleAggregateFunction(min, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{database}/{shard}/tables/src_skipped', '{replica}') ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO src_skipped VALUES (1, 0);
SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 'src_skipped' AND active AND column = 's';
ALTER TABLE dst_sum FETCH PARTITION tuple() FROM '/clickhouse/{database}/{shard}/tables/src_skipped';
ALTER TABLE dst_sum ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }

-- Both transfers through a table with the plain type are allowed, and the part still records `sum`,
-- so the `max` table refuses it after it is detached, until the column is changed to the plain type.
CREATE TABLE via_src (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE via_plain (k UInt8, s UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE via_dst (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO via_src VALUES (1, 10), (1, 20);
ALTER TABLE via_plain ATTACH PARTITION tuple() FROM via_src;
ALTER TABLE via_plain MOVE PARTITION tuple() TO TABLE via_dst;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 'via_dst' AND active AND column = 's';
ALTER TABLE via_dst DETACH PARTITION tuple();
ALTER TABLE via_dst ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE via_dst MODIFY COLUMN s UInt64;
ALTER TABLE via_dst ATTACH PARTITION tuple();
SELECT sum(s) FROM via_dst;

DROP TABLE src_sum;
DROP TABLE dst_max;
DROP TABLE dst_sum;
DROP TABLE own_replicated;
DROP TABLE own_plain;
DROP TABLE src_skipped;
DROP TABLE via_src;
DROP TABLE via_plain;
DROP TABLE via_dst;
