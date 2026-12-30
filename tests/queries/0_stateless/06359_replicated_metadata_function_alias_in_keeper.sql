-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: the test reads the ZooKeeper metadata of a ReplicatedMergeTree table.
-- Tag no-replicated-database: the test creates a second replica of one table explicitly.

-- https://github.com/ClickHouse/ClickHouse/issues/143960
-- Servers before 27.1 wrote the `ST_*` aliases to Keeper as is. The names are still kept there and in the local metadata,
-- so skip indexes, projections and constraints of such a table match after an upgrade.

DROP TABLE IF EXISTS t_06359_r1 SYNC;
DROP TABLE IF EXISTS t_06359_r2 SYNC;

CREATE TABLE t_06359_r1
(
    key UInt64,
    wkb String,
    INDEX i ST_PointFromWKB(wkb).1 TYPE minmax GRANULARITY 1,
    PROJECTION p (SELECT key, ST_PointFromWKB(wkb) AS pt ORDER BY pt),
    CONSTRAINT c CHECK ST_PointFromWKB(wkb).1 > 0
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06359', 'r1')
ORDER BY key;

SELECT countSubstrings(value, 'ST_PointFromWKB(wkb)')
FROM system.zookeeper
WHERE path IN ('/clickhouse/tables/' || currentDatabase() || '/t_06359', '/clickhouse/tables/' || currentDatabase() || '/t_06359/replicas/r1')
    AND name = 'metadata';

CREATE TABLE t_06359_r2 AS t_06359_r1
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06359', 'r2')
ORDER BY key;

DETACH TABLE t_06359_r1;
ATTACH TABLE t_06359_r1;

SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_06359_r1';

INSERT INTO t_06359_r1 VALUES (1, unhex('0101000000000000000000F03F0000000000000040'));
SYSTEM SYNC REPLICA t_06359_r2;
SELECT key, ST_PointFromWKB(wkb) FROM t_06359_r2;

DROP TABLE t_06359_r2 SYNC;
DROP TABLE t_06359_r1 SYNC;
