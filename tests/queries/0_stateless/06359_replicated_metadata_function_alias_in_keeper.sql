-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: the test rewrites the ZooKeeper metadata of a ReplicatedMergeTree table.
-- Tag no-replicated-database: the test creates a second replica of one table explicitly.

-- https://github.com/ClickHouse/ClickHouse/issues/143960
-- Function aliases kept in Keeper by older versions in skip indexes, projections and constraints match the normalized local metadata.

-- The AST fuzzer of the stress test could rewrite the `replaceAll` below and corrupt the `metadata` znode.
SET ast_fuzzer_runs = 0;
SET ast_fuzzer_any_query = 0;

DROP TABLE IF EXISTS t_06359_r1 SYNC;
DROP TABLE IF EXISTS t_06359_r2 SYNC;

CREATE TABLE t_06359_r1
(
    key UInt64,
    wkb String,
    s String,
    INDEX i ST_PointFromWKB(wkb).1 TYPE minmax GRANULARITY 1,
    PROJECTION p (SELECT key, LCASE(s) AS l ORDER BY l),
    CONSTRAINT c CHECK LCASE(s) != ''
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06359', 'r1')
ORDER BY key;

-- Put the aliases back into the Keeper metadata of the table and its replica, as servers before 27.1 wrote `ST_PointFromWKB`.
INSERT INTO system.zookeeper (path, name, value)
SELECT path, name, replaceAll(replaceAll(value, 'readWKBPoint(', 'ST_PointFromWKB('), 'lower(', 'LCASE(')
FROM system.zookeeper
WHERE path IN ('/clickhouse/tables/' || currentDatabase() || '/t_06359', '/clickhouse/tables/' || currentDatabase() || '/t_06359/replicas/r1')
    AND name = 'metadata';

SELECT value LIKE '%ST_PointFromWKB(wkb)%LCASE(s)%LCASE(s)%'
FROM system.zookeeper
WHERE path IN ('/clickhouse/tables/' || currentDatabase() || '/t_06359', '/clickhouse/tables/' || currentDatabase() || '/t_06359/replicas/r1')
    AND name = 'metadata';

CREATE TABLE t_06359_r2 AS t_06359_r1
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06359', 'r2')
ORDER BY key;

DETACH TABLE t_06359_r1;
ATTACH TABLE t_06359_r1;

SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_06359_r1';

INSERT INTO t_06359_r1 VALUES (1, unhex('0101000000000000000000F03F0000000000000040'), 'AbC');
SYSTEM SYNC REPLICA t_06359_r2;
SELECT key, ST_PointFromWKB(wkb), s FROM t_06359_r2;

DROP TABLE t_06359_r2 SYNC;
DROP TABLE t_06359_r1 SYNC;
