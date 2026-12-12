-- Tags: distributed

SET distributed_foreground_insert = 1;

CREATE TABLE src_local (x UInt64) ENGINE = Memory;
CREATE TABLE dst_local (x UInt64) ENGINE = Memory;
CREATE TABLE src_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), src_local);
CREATE TABLE dst_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), dst_local);
INSERT INTO src_local VALUES (1), (2), (3);

INSERT INTO dst_dist SELECT src_dist.x * 10 FROM src_dist WHERE src_dist.x > 1 SETTINGS parallel_distributed_insert_select = 0;
SELECT 0, arraySort(groupArray(x)) FROM dst_local;
TRUNCATE TABLE dst_local;
INSERT INTO dst_dist SELECT src_dist.x * 10 FROM src_dist WHERE src_dist.x > 1 SETTINGS parallel_distributed_insert_select = 1;
SELECT 1, arraySort(groupArray(x)) FROM dst_local;
TRUNCATE TABLE dst_local;
INSERT INTO dst_dist SELECT src_dist.x * 10 FROM src_dist WHERE src_dist.x > 1 SETTINGS parallel_distributed_insert_select = 2;
SELECT 2, arraySort(groupArray(x)) FROM dst_local;
TRUNCATE TABLE dst_local;

INSERT INTO dst_dist SELECT src_dist.* FROM src_dist WHERE x = 1 SETTINGS parallel_distributed_insert_select = 2;
INSERT INTO dst_dist SELECT s.x + 100 FROM src_dist AS s WHERE s.x < 3 SETTINGS parallel_distributed_insert_select = 2;
SELECT arraySort(groupArray(x)) FROM dst_local;

DROP TABLE src_dist;
DROP TABLE dst_dist;
DROP TABLE src_local;
DROP TABLE dst_local;
