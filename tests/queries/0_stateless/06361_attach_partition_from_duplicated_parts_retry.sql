-- Tags: zookeeper, no-shared-merge-tree
-- Tag no-shared-merge-tree: the fix is in `ReplicatedMergeTree`, `SharedMergeTree` does not attach partitions from `MergeTree`.
-- https://github.com/ClickHouse/ClickHouse/issues/143978
-- Retrying ATTACH PARTITION FROM must not attach byte-identical source parts again

DROP TABLE IF EXISTS src_06361;
DROP TABLE IF EXISTS dst_06361;

CREATE TABLE src_06361 (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
CREATE TABLE dst_06361 (k Int32, v Int32) ENGINE = ReplicatedMergeTree('/clickhouse/{database}/dst_06361', 'r1') PARTITION BY k ORDER BY v;

SYSTEM STOP MERGES src_06361;
SYSTEM STOP MERGES dst_06361;

INSERT INTO src_06361 VALUES (0, 1), (0, 2), (0, 3);
INSERT INTO src_06361 VALUES (0, 1), (0, 2), (0, 3);

ALTER TABLE dst_06361 ATTACH PARTITION 0 FROM src_06361;
SELECT count() FROM dst_06361;

ALTER TABLE dst_06361 ATTACH PARTITION 0 FROM src_06361;
SELECT count() FROM dst_06361;

ALTER TABLE dst_06361 ATTACH PARTITION 0 FROM src_06361;
SELECT count() FROM dst_06361;

DROP TABLE dst_06361;
DROP TABLE src_06361;
