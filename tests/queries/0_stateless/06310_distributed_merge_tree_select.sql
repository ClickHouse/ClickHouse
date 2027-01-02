-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test creates four replicas of a table in one server.

-- The two ways of processing a query on a replica that has only some of the parts:
-- the replicas that have the parts process them, or the replica reads the parts of other replicas by itself.

SET enable_distributed_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;
DROP TABLE IF EXISTS r4 SYNC;

CREATE TABLE r1 (k UInt64, g UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r2 (k UInt64, g UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r3 (k UInt64, g UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r4 (k UInt64, g UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r4') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;

INSERT INTO r1 SELECT number, number % 7, toString(number) FROM numbers(10000);
INSERT INTO r2 SELECT 10000 + number, number % 7, toString(number) FROM numbers(10000);
INSERT INTO r3 SELECT 20000 + number, number % 7, toString(number) FROM numbers(10000);
INSERT INTO r4 SELECT 30000 + number, number % 7, toString(number) FROM numbers(10000);
INSERT INTO r1 SELECT 40000 + number, number % 7, toString(number) FROM numbers(10000);
INSERT INTO r2 SELECT 50000 + number, number % 7, toString(number) FROM numbers(10000);

SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;
SYSTEM SYNC REPLICA r3;
SYSTEM SYNC REPLICA r4;

SELECT 'No replica has all parts', max(parts) < 6 FROM (SELECT count() AS parts FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table);

SELECT 'Aggregation';
SELECT count(), sum(k), uniqExact(v) FROM r1 SETTINGS log_comment = '06310_processed_by_replicas';
SELECT count(), sum(k), uniqExact(v) FROM r1 SETTINGS distributed_merge_tree_read_with_remote_io = 1, log_comment = '06310_remote_io';

SELECT 'GROUP BY';
SELECT g, count(), sum(k) FROM r3 GROUP BY g ORDER BY g;
SELECT g, count(), sum(k) FROM r3 GROUP BY g ORDER BY g SETTINGS distributed_merge_tree_read_with_remote_io = 1;

SELECT 'ORDER BY with LIMIT';
SELECT k, v FROM r2 WHERE g = 3 ORDER BY k DESC LIMIT 3;
SELECT k, v FROM r2 WHERE g = 3 ORDER BY k DESC LIMIT 3 SETTINGS distributed_merge_tree_read_with_remote_io = 1;

SELECT 'DISTINCT';
SELECT DISTINCT g FROM r4 ORDER BY g;

SELECT 'A condition on the primary key';
SELECT count(), min(k), max(k) FROM r4 WHERE k BETWEEN 15000 AND 44999;
SELECT count(), min(k), max(k) FROM r4 WHERE k BETWEEN 15000 AND 44999 SETTINGS distributed_merge_tree_read_with_remote_io = 1;

SELECT 'The virtual column of the part';
SELECT _part, count() FROM r1 GROUP BY _part ORDER BY _part;

SELECT 'The queries that are processed by one replica: a join, a subquery';
SELECT count() FROM r1 AS a INNER JOIN r2 AS b ON a.k = b.k WHERE a.g = 1;
SELECT count() FROM r1 WHERE k IN (SELECT k FROM r2 WHERE g = 2);

SELECT 'The plan of a query that is processed by the replicas that have the parts';
SELECT countIf(explain LIKE '%Read from the replicas of a DistributedMergeTree table%'), countIf(explain LIKE '%MergingAggregated%')
FROM (EXPLAIN SELECT g, count() FROM r1 GROUP BY g SETTINGS enable_parallel_replicas = 0);

SELECT 'The plan of a query that reads the parts of other replicas by itself';
SELECT countIf(explain LIKE '%Read from the replicas of a DistributedMergeTree table%'), countIf(explain LIKE '%MergingAggregated%')
FROM (EXPLAIN SELECT g, count() FROM r1 GROUP BY g SETTINGS enable_parallel_replicas = 0, distributed_merge_tree_read_with_remote_io = 1);

SYSTEM FLUSH LOGS query_log;

SELECT 'The queries that were sent to other replicas';
SELECT log_comment, countIf(is_initial_query = 0) > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND initial_query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment IN ('06310_processed_by_replicas', '06310_remote_io')
)
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
DROP TABLE r4 SYNC;

-- A query with FINAL merges the rows of different parts, and the parts are on different replicas:
-- such a query is processed by the replica that has received it.
CREATE TABLE f1 (k UInt64, v UInt64) ENGINE = DistributedReplacingMergeTree('/clickhouse/tables/{database}/f', 'r1', v) ORDER BY k
    SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;
CREATE TABLE f2 (k UInt64, v UInt64) ENGINE = DistributedReplacingMergeTree('/clickhouse/tables/{database}/f', 'r2', v) ORDER BY k
    SETTINGS distributed_replicas_per_part = 1, max_replicated_merges_in_queue = 0;

INSERT INTO f1 SELECT number, 1 FROM numbers(1000);
INSERT INTO f2 SELECT number, 2 FROM numbers(500, 1000);

SYSTEM SYNC REPLICA f1;
SYSTEM SYNC REPLICA f2;

SELECT 'FINAL';
SELECT 'Every replica has one part', min(parts), max(parts) FROM (SELECT count() AS parts FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table);
SELECT count(), sum(v) FROM f1;
SELECT count(), sum(v) FROM f1 FINAL;
SELECT count(), sum(v) FROM f2 FINAL;

DROP TABLE f1 SYNC;
DROP TABLE f2 SYNC;
