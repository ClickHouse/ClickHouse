-- Tags: replica, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: SharedMergeTree has no fetches.
-- Tag no-replicated-database: explicit replicas share one ZooKeeper path.

DROP TABLE IF EXISTS src_r1 SYNC;
DROP TABLE IF EXISTS src_r2 SYNC;
DROP TABLE IF EXISTS src_r3 SYNC;
DROP TABLE IF EXISTS merged_r1 SYNC;
DROP TABLE IF EXISTS merged_r2 SYNC;

CREATE TABLE src_r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r1') ORDER BY x
    SETTINGS max_replicated_merges_in_queue = 0;
CREATE TABLE src_r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r2') ORDER BY x
    SETTINGS max_replicated_merges_in_queue = 0;
CREATE TABLE src_r3 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r3') ORDER BY x
    SETTINGS max_replicated_merges_in_queue = 0;

INSERT INTO src_r1 VALUES (1);
INSERT INTO src_r1 VALUES (2);
INSERT INTO src_r1 VALUES (3);
INSERT INTO src_r1 VALUES (4);
INSERT INTO src_r1 VALUES (5);
SYSTEM SYNC REPLICA src_r2;
SYSTEM SYNC REPLICA src_r3;
SYSTEM FLUSH LOGS zookeeper_log;

-- Fetches of new parts don't list the parts of other replicas.
SELECT countIf(toString(op_num) LIKE '%List%' AND path LIKE '%/' || currentDatabase() || '/src/replicas/%/parts') < 5
FROM system.zookeeper_log
WHERE event_date >= yesterday() AND type = 'Request' AND event_time >= (
    SELECT min(event_time) FROM system.zookeeper_log
    WHERE event_date >= yesterday() AND type = 'Request' AND op_num = 'Create' AND path LIKE '%/' || currentDatabase() || '/src/replicas/r1/parts/%');

-- A source that can't send the part doesn't block the fetch.
SYSTEM STOP FETCHES src_r3;
INSERT INTO src_r1 VALUES (6);
SYSTEM SYNC REPLICA src_r2;
SYSTEM STOP REPLICATED SENDS src_r1;
SYSTEM START FETCHES src_r3;
SYSTEM SYNC REPLICA src_r3;
SYSTEM START REPLICATED SENDS src_r1;
SELECT count() FROM src_r3;

-- A replica that has a merge of the parts in its queue fetches the merged part once.
CREATE TABLE merged_r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/merged', 'r1') ORDER BY x;
CREATE TABLE merged_r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/merged', 'r2') ORDER BY x;
SYSTEM STOP FETCHES merged_r2;
INSERT INTO merged_r1 VALUES (1);
INSERT INTO merged_r1 VALUES (2);
INSERT INTO merged_r1 VALUES (3);
OPTIMIZE TABLE merged_r1 FINAL;
SYSTEM SYNC REPLICA merged_r2 PULL;
SYSTEM START FETCHES merged_r2;
SYSTEM SYNC REPLICA merged_r2;
SYSTEM FLUSH LOGS part_log;
SELECT count() FROM system.part_log WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 'merged_r2' AND event_type = 'DownloadPart' AND error = 0;

DROP TABLE src_r1 SYNC;
DROP TABLE src_r2 SYNC;
DROP TABLE src_r3 SYNC;
DROP TABLE merged_r1 SYNC;
DROP TABLE merged_r2 SYNC;
