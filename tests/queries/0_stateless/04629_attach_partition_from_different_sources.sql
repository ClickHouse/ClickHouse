-- Tags: zookeeper

-- Attaching identical data from two different source tables must not be deduplicated
-- against each other (issue #105632), while a retry of the attach from the same source
-- table must still be deduplicated.

DROP TABLE IF EXISTS dst_105632 SYNC;
DROP TABLE IF EXISTS src1_105632;
DROP TABLE IF EXISTS src2_105632;

CREATE TABLE dst_105632 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_105632', 'r1')
PARTITION BY k ORDER BY v;

CREATE TABLE src1_105632 (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
CREATE TABLE src2_105632 (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;

-- Identical data in both source tables, so the parts have identical checksums.
INSERT INTO src1_105632 VALUES (0, 1), (0, 2), (0, 3);
INSERT INTO src2_105632 VALUES (0, 1), (0, 2), (0, 3);

ALTER TABLE dst_105632 ATTACH PARTITION 0 FROM src1_105632;
SELECT 'after attach from src1', count() FROM dst_105632;

-- Identical data from a different source table: must be attached, not deduplicated.
ALTER TABLE dst_105632 ATTACH PARTITION 0 FROM src2_105632;
SELECT 'after attach from src2', count() FROM dst_105632;

-- The same operation repeated from the same source table must still be deduplicated.
ALTER TABLE dst_105632 ATTACH PARTITION 0 FROM src1_105632;
SELECT 'after repeated attach from src1', count() FROM dst_105632;

-- A retry issued through another replica of the destination table, using another replica of a replicated
-- source table, must be deduplicated: the replicas of the source table have different local UUIDs, but the
-- same shared table identity.
CREATE TABLE src_r1_105632 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_105632', 'r1')
PARTITION BY k ORDER BY v;
CREATE TABLE src_r2_105632 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_105632', 'r2')
PARTITION BY k ORDER BY v;
CREATE TABLE dst_r2_105632 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_105632', 'r2')
PARTITION BY k ORDER BY v;

INSERT INTO src_r1_105632 VALUES (1, 1), (1, 2), (1, 3);
SYSTEM SYNC REPLICA src_r2_105632;
SYSTEM SYNC REPLICA dst_r2_105632;

ALTER TABLE dst_105632 ATTACH PARTITION 1 FROM src_r1_105632;
SELECT 'after attach from replicated source', count() FROM dst_105632 WHERE k = 1;
SYSTEM SYNC REPLICA dst_r2_105632;
ALTER TABLE dst_r2_105632 ATTACH PARTITION 1 FROM src_r2_105632;
SYSTEM SYNC REPLICA dst_105632;
SELECT 'after retry through other replicas', count() FROM dst_105632 WHERE k = 1;

-- A block id in the legacy format (without the source table identity), written by an older version,
-- must still deduplicate a retry of the same attach.
CREATE TABLE dst_legacy_105632 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_legacy_105632', 'r1')
PARTITION BY k ORDER BY v;

INSERT INTO system.zookeeper (path, name, value)
SELECT
    (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 'dst_legacy_105632') || '/blocks',
    '0_replace_from_' || extract(name, '^0_replace_from_[0-9A-F]+_([0-9A-F]+)$'),
    ''
FROM system.zookeeper
WHERE path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 'dst_105632') || '/blocks'
    AND name LIKE '0_replace_from_%';

ALTER TABLE dst_legacy_105632 ATTACH PARTITION 0 FROM src1_105632;
SELECT 'after attach with legacy block id', count() FROM dst_legacy_105632;

DROP TABLE dst_105632 SYNC;
DROP TABLE dst_r2_105632 SYNC;
DROP TABLE dst_legacy_105632 SYNC;
DROP TABLE src_r1_105632 SYNC;
DROP TABLE src_r2_105632 SYNC;
DROP TABLE src1_105632;
DROP TABLE src2_105632;
