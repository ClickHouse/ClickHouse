-- Tags: zookeeper, no-replicated-database, no-ordinary-database, no-shared-merge-tree
-- no-replicated-database, no-ordinary-database, no-shared-merge-tree: `ATTACH ... AS [NOT] REPLICATED` needs a MergeTree table in an Atomic database.

-- A retry of `ATTACH PARTITION FROM` must be deduplicated even if the source table was converted between
-- `ReplicatedMergeTree` and `MergeTree` in between: the conversion keeps the table UUID and the data.

DROP TABLE IF EXISTS dst SYNC;
DROP TABLE IF EXISTS src_r SYNC;
DROP TABLE IF EXISTS src_m SYNC;
DROP TABLE IF EXISTS src_r1 SYNC;
DROP TABLE IF EXISTS src_r2 SYNC;

CREATE TABLE dst (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1')
PARTITION BY k ORDER BY v;

-- `ReplicatedMergeTree` converted to `MergeTree`.
CREATE TABLE src_r (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_r', 'r1')
PARTITION BY k ORDER BY v;
INSERT INTO src_r VALUES (0, 1), (0, 2), (0, 3);

ALTER TABLE dst ATTACH PARTITION 0 FROM src_r;
SELECT 'replicated source', count() FROM dst WHERE k = 0;
DETACH TABLE src_r SYNC;
ATTACH TABLE src_r AS NOT REPLICATED;
ALTER TABLE dst ATTACH PARTITION 0 FROM src_r;
SELECT 'retry after conversion to MergeTree', count() FROM dst WHERE k = 0;

-- `MergeTree` converted to `ReplicatedMergeTree`.
CREATE TABLE src_m (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
INSERT INTO src_m VALUES (1, 1), (1, 2), (1, 3);

ALTER TABLE dst ATTACH PARTITION 1 FROM src_m;
SELECT 'non-replicated source', count() FROM dst WHERE k = 1;
DETACH TABLE src_m SYNC;
ATTACH TABLE src_m AS REPLICATED;
SYSTEM RESTORE REPLICA src_m;
ALTER TABLE dst ATTACH PARTITION 1 FROM src_m;
SELECT 'retry after conversion to ReplicatedMergeTree', count() FROM dst WHERE k = 1;

-- The second replica of a `ReplicatedMergeTree` converted to `MergeTree`: its UUID differs from the shared ID,
-- which was initialized from the UUID of the first replica.
CREATE TABLE src_r1 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_r12', 'r1')
PARTITION BY k ORDER BY v;
CREATE TABLE src_r2 (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_r12', 'r2')
PARTITION BY k ORDER BY v;
INSERT INTO src_r1 VALUES (2, 1), (2, 2), (2, 3);
SYSTEM SYNC REPLICA src_r2;

ALTER TABLE dst ATTACH PARTITION 2 FROM src_r2;
SELECT 'second replica of replicated source', count() FROM dst WHERE k = 2;
DETACH TABLE src_r2 SYNC;
ATTACH TABLE src_r2 AS NOT REPLICATED;
ALTER TABLE dst ATTACH PARTITION 2 FROM src_r2;
SELECT 'retry after conversion of the second replica to MergeTree', count() FROM dst WHERE k = 2;
ALTER TABLE dst ATTACH PARTITION 2 FROM src_r1;
SELECT 'retry from the first replica', count() FROM dst WHERE k = 2;

DROP TABLE dst SYNC;
DROP TABLE src_r SYNC;
DROP TABLE src_m SYNC;
DROP TABLE src_r1 SYNC;
DROP TABLE src_r2 SYNC;
