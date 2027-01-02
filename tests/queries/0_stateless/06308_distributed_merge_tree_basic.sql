-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test creates four replicas of a table in one server.

-- A table with four replicas where every part is stored by two of them.
-- Every replica sees all rows: it reads the parts that it does not have from the replicas that have them.

SET enable_distributed_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;
DROP TABLE IF EXISTS r4 SYNC;

CREATE TABLE r1 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r2 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r3 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r4 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r4') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;

INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
INSERT INTO r2 SELECT 1000 + number, toString(number) FROM numbers(1000);
INSERT INTO r3 SELECT 2000 + number, toString(number) FROM numbers(1000);
INSERT INTO r4 SELECT 3000 + number, toString(number) FROM numbers(1000);
INSERT INTO r1 SELECT 4000 + number, toString(number) FROM numbers(1000);
INSERT INTO r2 SELECT 5000 + number, toString(number) FROM numbers(1000);
INSERT INTO r3 SELECT 6000 + number, toString(number) FROM numbers(1000);
INSERT INTO r4 SELECT 7000 + number, toString(number) FROM numbers(1000);

SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;
SYSTEM SYNC REPLICA r3;
SYSTEM SYNC REPLICA r4;

SELECT 'The rows that every replica sees';
SELECT 'r1', count(), sum(k), sum(length(v)) FROM r1;
SELECT 'r2', count(), sum(k), sum(length(v)) FROM r2;
SELECT 'r3', count(), sum(k), sum(length(v)) FROM r3;
SELECT 'r4', count(), sum(k), sum(length(v)) FROM r4;

SELECT 'A query with a condition on the primary key';
SELECT 'r1', count(), min(k), max(k) FROM r1 WHERE k BETWEEN 2500 AND 5499;
SELECT 'r4', count(), min(k), max(k) FROM r4 WHERE k BETWEEN 2500 AND 5499;

SELECT 'The parts of the table and the number of replicas that have each of them';
SELECT part_name, countIf(name LIKE 'replica:%') AS replicas, count() AS nodes
FROM
(
    SELECT substring(path, length('/clickhouse/tables/' || currentDatabase() || '/t/parts/all/') + 1) AS part_name, name
    FROM system.zookeeper
    WHERE path IN
    (
        SELECT '/clickhouse/tables/' || currentDatabase() || '/t/parts/all/' || name
        FROM system.zookeeper
        WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts/all'
    )
)
GROUP BY part_name
ORDER BY part_name;

SELECT 'The number of local parts of all replicas, and whether no replica has all parts';
SELECT sum(parts), max(parts) < 8
FROM
(
    SELECT table, count() AS parts
    FROM system.parts
    WHERE database = currentDatabase() AND active
    GROUP BY table
);

SELECT 'The replicas that are working';
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/active_replicas' ORDER BY name;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
DROP TABLE r4 SYNC;
