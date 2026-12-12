-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- With `persist_ttl_merge_times`, the time of a TTL merge is written to the result part. It is the time when the merge was assigned,
-- which is kept in the node of the part in Keeper, so the replicas that execute the same merge at different times write equal parts:
-- the result of a replica is not rejected as different from the result of another one.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_ttl_merge_times_r1 SYNC;
DROP TABLE IF EXISTS t_ttl_merge_times_r2 SYNC;

CREATE TABLE t_ttl_merge_times_r1 (key UInt64, d DateTime)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_merge_times', 'r1')
ORDER BY key TTL d
SETTINGS persist_ttl_merge_times = 1, merge_with_ttl_timeout = 86400, max_number_of_merges_with_ttl_in_pool = 1000;

CREATE TABLE t_ttl_merge_times_r2 (key UInt64, d DateTime)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_merge_times', 'r2')
ORDER BY key TTL d
SETTINGS persist_ttl_merge_times = 1, merge_with_ttl_timeout = 86400, max_number_of_merges_with_ttl_in_pool = 1000;

-- A merge is not assigned until both replicas have the inserted part:
-- a replica that does not have a source part of a merge fetches the result from the replica that has executed the merge.
SYSTEM STOP MERGES t_ttl_merge_times_r1;
SYSTEM STOP MERGES t_ttl_merge_times_r2;

INSERT INTO t_ttl_merge_times_r1 VALUES (1, now() - 1000), (2, '2100-01-01 00:00:00');
SYSTEM SYNC REPLICA t_ttl_merge_times_r2;

-- The first replica assigns the TTL merge (by this query or by a background task) and executes it.
-- The second replica does not execute merges, and it does not fetch the result either.
SYSTEM STOP FETCHES t_ttl_merge_times_r2;
SYSTEM START MERGES t_ttl_merge_times_r1;
OPTIMIZE TABLE t_ttl_merge_times_r1;
SYSTEM SYNC REPLICA t_ttl_merge_times_r1;

-- The second replica executes the merge at another second of the clock.
SELECT sleep(1.1) FORMAT Null;
SYSTEM START MERGES t_ttl_merge_times_r2;
SYSTEM START FETCHES t_ttl_merge_times_r2;
SYSTEM SYNC REPLICA t_ttl_merge_times_r2;

SELECT key FROM t_ttl_merge_times_r1 ORDER BY key;
SELECT key FROM t_ttl_merge_times_r2 ORDER BY key;

SYSTEM FLUSH LOGS part_log;

-- A merge with an error would mean that the result of the replica differs from the result of the other replica.
SELECT table, countIf(merge_reason = 'TTLDeleteMerge' AND error = 0), countIf(error != 0)
FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't\_ttl\_merge\_times\_r_' AND event_type = 'MergeParts'
GROUP BY table ORDER BY table;

DROP TABLE t_ttl_merge_times_r1 SYNC;
DROP TABLE t_ttl_merge_times_r2 SYNC;
